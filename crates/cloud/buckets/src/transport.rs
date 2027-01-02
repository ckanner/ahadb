//! HTTPS-only transport. A worker owns one bounded connection pool and
//! current-thread runtime. All attempts share an absolute job deadline.
use super::*;
use http::{HeaderMap, StatusCode, header};
use reqwest::{Certificate, Response};
use sign::Signed;
use std::{future::Future, io};
use tokio::runtime::{Builder, Handle, Runtime};

pub(super) struct Channel {
    pub host: String,
    pub local: bool,
    client: reqwest::Client,
    runtime: Option<Runtime>,
}

impl Drop for Channel {
    fn drop(&mut self) {
        // Canceled workers may be dropped from a supervisor's async context.
        self.runtime
            .take()
            .expect("owned runtime")
            .shutdown_background();
    }
}

impl Channel {
    pub(super) fn open(mut host: String, route: Route) -> Result<Self> {
        let builder = reqwest::Client::builder()
            .tls_backend_rustls()
            .tls_version_min(reqwest::tls::Version::TLS_1_2)
            .https_only(true)
            .no_proxy()
            .no_decompression()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .pool_max_idle_per_host(1)
            .pool_idle_timeout(Duration::from_secs(15));
        let local = matches!(route, Route::Loopback { .. });
        let client = if let Route::Loopback {
            address,
            certificate,
        } = route
        {
            if !address.ip().is_loopback() || address.port() == 0 || certificate.len() > 16 * 1024 {
                return Err(Fault::Credentials);
            }
            host.push_str(".invalid");
            Certificate::from_der(&certificate)
                .and_then(|ca| builder.tls_certs_only([ca]).resolve(&host, address).build())
        } else {
            builder.build()
        }
        .map_err(|_| Fault::Unavailable)?;
        let runtime = Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build();
        Self::attach(host, local, client, runtime)
    }

    pub(super) fn attach(
        host: String,
        local: bool,
        client: reqwest::Client,
        runtime: io::Result<Runtime>,
    ) -> Result<Self> {
        Ok(Self {
            host,
            local,
            client,
            runtime: Some(runtime.map_err(|_| Fault::Unavailable)?),
        })
    }

    pub(super) fn run<T>(
        &self,
        until: Instant,
        work: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        if Handle::try_current().is_ok() {
            return Err(Fault::Unavailable);
        }
        if until <= Instant::now() {
            return Err(Fault::Throttled);
        }
        let runtime = self.runtime.as_ref().expect("owned runtime");
        runtime.block_on(async {
            tokio::time::timeout_at(until.into(), work)
                .await
                .map_err(|_| Fault::Timeout)?
        })
    }

    pub(super) fn create(&self, request: Signed, bytes: &[u8], until: Instant) -> Result<Creation> {
        self.run(until, async {
            // A disconnect can happen after the service durably created the
            // object. T40/T41 must compare via a separate read-only grant.
            let response = self
                .client
                .put(request.url)
                .headers(request.headers)
                .body(bytes.to_vec())
                .send()
                .await
                .map_err(|error| {
                    if error.is_connect() {
                        Fault::Unavailable
                    } else {
                        Fault::Timeout
                    }
                })?;
            match response.status() {
                StatusCode::OK => {
                    attributes(response.headers())?;
                    Ok(Creation::Created)
                }
                StatusCode::PRECONDITION_FAILED => Ok(Creation::Exists),
                code => Err(status(code, Access::Create)),
            }
        })
    }

    pub(super) fn fetch(&self, request: Signed, size: usize, until: Instant) -> Result<Vec<u8>> {
        self.run(until, async {
            let response = self
                .client
                .get(request.url)
                .headers(request.headers)
                .send()
                .await
                .map_err(|_| Fault::Unavailable)?;
            if response.status() != StatusCode::OK {
                return Err(status(response.status(), Access::Read));
            }
            attributes(response.headers())?;
            receive(response, size).await
        })
    }
}

pub(super) fn status(code: StatusCode, access: Access) -> Fault {
    match code.as_u16() {
        401 | 403 => Fault::Credentials,
        404 if access == Access::Read => Fault::Missing,
        408 | 504 => Fault::Timeout,
        429 | 503 => Fault::Throttled,
        // Includes redirects and 409 conflict. A conflict is not proof of
        // an existing object. The caller can reschedule the unchanged job.
        _ => Fault::Unavailable,
    }
}

pub(super) fn attributes(headers: &HeaderMap) -> Result<()> {
    // Never silently consume a range, decoded, redirected, versioned or
    // link-resolved representation of what was requested as an exact GET.
    for name in [
        "content-range",
        "content-encoding",
        "transfer-encoding",
        "x-amz-version-id",
        "x-tos-version-id",
        "x-tos-object-type",
        "x-amz-delete-marker",
        "x-tos-delete-marker",
        "x-tos-symlink-target",
    ] {
        if headers.contains_key(name) {
            return Err(Fault::Unavailable);
        }
    }
    let mut classes = headers
        .get_all("x-amz-storage-class")
        .iter()
        .chain(headers.get_all("x-tos-storage-class").iter());
    if classes.next().is_some_and(|v| v != "STANDARD") || classes.next().is_some() {
        return Err(Fault::Unavailable);
    }
    let mut tags = headers.get_all(header::ETAG).iter();
    let etag = tags.next().ok_or(Fault::Unavailable)?.as_bytes();
    if tags.next().is_some()
        || !(3..=1024).contains(&etag.len())
        || etag[0] != b'"'
        || etag[etag.len() - 1] != b'"'
        || !etag[1..etag.len() - 1]
            .iter()
            .all(|b| b.is_ascii_graphic() && *b != b'"')
    {
        return Err(Fault::Unavailable);
    }
    Ok(())
}

pub(super) async fn receive(mut response: Response, size: usize) -> Result<Vec<u8>> {
    let mut widths = response.headers().get_all(header::CONTENT_LENGTH).iter();
    let expected = size.to_string();
    if widths.next().map(|v| v.as_bytes()) != Some(expected.as_bytes()) || widths.next().is_some() {
        return Err(Fault::Unavailable);
    }
    let mut bytes = Vec::with_capacity(size);
    while let Some(chunk) = response.chunk().await.map_err(|_| Fault::Unavailable)? {
        if chunk.len() > size - bytes.len() {
            return Err(Fault::Unavailable);
        }
        bytes.extend_from_slice(&chunk);
    }
    if bytes.len() != size {
        return Err(Fault::Unavailable);
    }
    Ok(bytes)
}
