//! A narrow request envelope. The only accepted paths are canonical
//! ASCII archive keys, with no query string or path rewriting.
use super::*;
use aws_lc_rs::hmac;
use http::{
    HeaderMap, Method, Request,
    header::{AUTHORIZATION, IF_NONE_MATCH},
};
use object_store::{
    aws::{AwsAuthorizer, AwsCredential},
    client::HttpRequestBody,
};
use std::collections::BTreeMap;

pub(super) struct Signed {
    pub url: String,
    pub headers: HeaderMap,
}

fn valid(value: &str, limit: usize) -> bool {
    (1..=limit).contains(&value.len()) && value.bytes().all(|b| b.is_ascii_graphic())
}

struct Session {
    key_id: String,
    secret_key: String,
    token: String,
}

fn temporary(credential: Credential) -> Result<Session> {
    let (key_id, secret_key, token) = match credential {
        Credential::Synthetic => (
            "synthetic".to_string(),
            "local-only".to_string(),
            "contract".to_string(),
        ),
        Credential::Temporary { key, secret, token } => (key, secret, token),
    };
    if !valid(&key_id, 128)
        || !key_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        || !valid(&secret_key, 256)
        || !valid(&token, 8192)
    {
        return Err(Fault::Credentials);
    }
    Ok(Session {
        key_id,
        secret_key,
        token,
    })
}

pub(super) fn request(
    host: &str,
    service: &Service,
    credential: Credential,
    key: &str,
    body: Option<&[u8]>,
) -> Result<Signed> {
    let session = temporary(credential)?;
    let url = format!("https://{host}/{key}");
    let digest = Sha256::digest(body.unwrap_or_default()).into();
    let write = body.is_some();
    let method = if write { Method::PUT } else { Method::GET };
    let headers = match service {
        Service::S3 { region, account } => {
            let auth = AwsCredential {
                key_id: session.key_id,
                secret_key: session.secret_key,
                token: Some(session.token),
            };
            aws(&url, method, region, account, &auth, digest)
        }
        Service::Tos { region, .. } => {
            let now = chrono::Utc::now().format("%Y%m%dT%H%M%SZ").to_string();
            tos(host, key, method, region, &session, digest, &now)
        }
    }?;
    Ok(Signed { url, headers })
}

fn private(mut headers: HeaderMap, name: &str) -> HeaderMap {
    headers
        .get_mut(AUTHORIZATION)
        .expect("signed request")
        .set_sensitive(true);
    headers
        .get_mut(name)
        .expect("temporary session")
        .set_sensitive(true);
    headers
}

pub(super) fn aws(
    url: &str,
    method: Method,
    region: &str,
    account: &str,
    session: &AwsCredential,
    digest: Digest,
) -> Result<HeaderMap> {
    let mut builder = Request::builder()
        .uri(url)
        .method(method.clone())
        .header("x-amz-expected-bucket-owner", account);
    if method == Method::PUT {
        builder = builder
            .header(IF_NONE_MATCH, "*")
            .header("x-amz-storage-class", "STANDARD");
    }
    let mut request = builder
        .body(HttpRequestBody::empty())
        .map_err(|_| Fault::Credentials)?;
    // Supplying the digest signs the exact bytes, including an empty GET.
    AwsAuthorizer::new(session, "s3", region)
        .try_authorize(&mut request, Some(&digest))
        .map_err(|_| Fault::Credentials)?;
    Ok(private(
        request.into_parts().0.headers,
        "x-amz-security-token",
    ))
}

fn mac(key: &[u8], bytes: &[u8]) -> hmac::Tag {
    hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, key), bytes)
}

// Native TOS V4 single-part signing. TOS derives the date key directly
// from the secret, with scope <date>/<region>/tos/request.
pub(super) fn signature(secret: &str, region: &str, day: &str, to_sign: &str) -> String {
    let date = mac(secret.as_bytes(), day.as_bytes());
    let regional = mac(date.as_ref(), region.as_bytes());
    let service = mac(regional.as_ref(), b"tos");
    let signing = mac(service.as_ref(), b"request");
    hex(mac(signing.as_ref(), to_sign.as_bytes()).as_ref())
}

pub(super) fn canonical(
    method: &Method,
    key: &str,
    headers: &BTreeMap<&str, &str>,
    digest: &str,
) -> (String, String) {
    let names = headers.keys().copied().collect::<Vec<_>>().join(";");
    let values = headers
        .iter()
        .map(|(name, value)| format!("{name}:{value}\n"))
        .collect::<String>();
    let canonical = format!("{method}\n/{key}\n\n{values}\n{names}\n{digest}");
    (names, hex(&Sha256::digest(canonical)))
}

fn tos(
    host: &str,
    key: &str,
    method: Method,
    region: &str,
    session: &Session,
    digest: Digest,
    now: &str,
) -> Result<HeaderMap> {
    let digest = hex(&digest);
    let token = session.token.as_str();
    let mut headers = BTreeMap::from([
        ("host", host),
        ("x-tos-date", now),
        ("x-tos-content-sha256", digest.as_str()),
        ("x-tos-security-token", token),
    ]);
    if method == Method::PUT {
        headers.insert("if-none-match", "*");
        headers.insert("x-tos-storage-class", "STANDARD");
    }
    let (signed, hash) = canonical(&method, key, &headers, &digest);
    let day = &now[..8];
    let scope = format!("{day}/{region}/tos/request");
    let algorithm = "TOS4-HMAC-SHA256";
    let to_sign = format!("{algorithm}\n{now}\n{scope}\n{hash}");
    let signature = signature(&session.secret_key, region, day, &to_sign);
    let authorization = format!(
        "{algorithm} Credential={}/{scope},SignedHeaders={signed}, Signature={signature}",
        session.key_id
    );
    let mut builder = Request::builder().header(AUTHORIZATION, authorization);
    for (name, value) in headers {
        builder = builder.header(name, value)
    }
    builder
        .body(())
        .map(|r| private(r.into_parts().0.headers, "x-tos-security-token"))
        .map_err(|_| Fault::Credentials)
}
