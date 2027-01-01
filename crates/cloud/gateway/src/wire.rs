//! Strict request metadata. SQL and result encoding belong to the backend.
use std::num::NonZeroU32;
use std::str::FromStr;

use ahadb_decision::{Digest, Id};
use axum::body::Body;
use bytes::Bytes;
use http_body_util::BodyExt;
use hyper::http::{HeaderMap, Method, Response, StatusCode, header, request::Parts};

use crate::{Action, BODY_BYTES, HEADER_BYTES, Outcome, QUERY_BODY_BYTES, Target};

pub(crate) struct Head<'a> {
    pub action: Action,
    pub target: Target,
    pub bearer: &'a str,
    pub epoch: u64,
    pub id: Id,
    pub fingerprint: Digest,
    pub timeout_ms: NonZeroU32,
    pub length: Option<usize>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Failure {
    Path,
    Method,
    Headers,
    Malformed,
    BodyLimit,
    Busy,
    Expired,
    Backend(Outcome),
}

pub(crate) fn respond(result: Result<Bytes, Failure>) -> Response<Body> {
    use Failure::*;
    use StatusCode as S;
    let (status, body) = match result {
        Ok(bytes) => (S::OK, Body::from(bytes)),
        Err(error) => {
            let (status, code) = match error {
                Path => (S::NOT_FOUND, "NOT_ADMITTED"),
                Method => (S::METHOD_NOT_ALLOWED, "NOT_ADMITTED"),
                Headers => (S::REQUEST_HEADER_FIELDS_TOO_LARGE, "NOT_ADMITTED"),
                Malformed => (S::BAD_REQUEST, "NOT_ADMITTED"),
                BodyLimit => (S::PAYLOAD_TOO_LARGE, "NOT_ADMITTED"),
                Busy | Backend(Outcome::NotAdmitted) => (S::TOO_MANY_REQUESTS, "NOT_ADMITTED"),
                Expired => (S::REQUEST_TIMEOUT, "NOT_ADMITTED"),
                Backend(Outcome::Denied) => (S::FORBIDDEN, "DENIED"),
                Backend(Outcome::Unknown) => (S::GATEWAY_TIMEOUT, "UNKNOWN"),
                Backend(Outcome::Cancelled) => (S::CONFLICT, "CANCELLED"),
                Backend(Outcome::IdentityMismatch) => (S::CONFLICT, "IDENTITY_MISMATCH"),
                Backend(Outcome::CursorInvalid) => (S::CONFLICT, "CURSOR_INVALID"),
                Backend(Outcome::QueryInvalid) => (S::UNPROCESSABLE_ENTITY, "QUERY_INVALID"),
                Backend(Outcome::Retired) => (S::GONE, "RETIRED"),
            };
            (status, Body::from(format!(r#"{{"code":"{code}"}}"#)))
        }
    };
    let mut response = Response::builder().status(status);
    if status == S::METHOD_NOT_ALLOWED {
        response = response.header(header::ALLOW, "POST");
    }
    response
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::CACHE_CONTROL, "no-store")
        .body(body)
        .expect("static response fields")
}

fn field<'a>(headers: &'a HeaderMap, name: &str) -> Result<&'a str, Failure> {
    let mut values = headers.get_all(name).iter();
    let value = values.next().ok_or(Failure::Malformed)?;
    if values.next().is_some() {
        return Err(Failure::Malformed);
    }
    value.to_str().map_err(|_| Failure::Malformed)
}

fn positive<T: FromStr>(value: &str) -> Result<T, Failure> {
    if value.starts_with(['+', '0']) {
        return Err(Failure::Malformed);
    }
    value.parse().map_err(|_| Failure::Malformed)
}

fn fingerprint(value: &str) -> Result<Digest, Failure> {
    // HeaderValue::to_str has already rejected non-visible ASCII bytes.
    if value.len() != 64
        || value
            .bytes()
            .any(|b| !b.is_ascii_hexdigit() || b.is_ascii_uppercase())
    {
        return Err(Failure::Malformed);
    }
    let mut bytes = [0; 32];
    for (i, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&value[2 * i..2 * i + 2], 16).expect("validated hexadecimal");
    }
    Ok(bytes)
}

fn check_headers(parts: &Parts) -> Result<(), Failure> {
    // Include method, scheme, path and authority with their field overhead.
    let mut bytes = 4 * 32
        + ":method:scheme:path:authority".len()
        + parts.method.as_str().len()
        + parts.uri.to_string().len();
    for (name, value) in &parts.headers {
        bytes += 32 + name.as_str().len() + value.len();
        if name.as_str().starts_with("ahadb-")
            && !matches!(
                name.as_str(),
                "ahadb-target" | "ahadb-request" | "ahadb-fingerprint" | "ahadb-timeout-ms"
            )
        {
            return Err(Failure::Malformed);
        }
    }
    if bytes > HEADER_BYTES || parts.headers.len() > 64 {
        return Err(Failure::Headers);
    }
    Ok(())
}

fn limit(action: Action) -> usize {
    if action == Action::Query {
        QUERY_BODY_BYTES
    } else {
        BODY_BYTES
    }
}

pub(crate) fn parse(action: Action, parts: &Parts) -> Result<Head<'_>, Failure> {
    use Failure::Malformed;
    if parts.method != Method::POST {
        return Err(Failure::Method);
    }
    check_headers(parts)?;
    let headers = &parts.headers;
    if !matches!(
        parts.version,
        hyper::Version::HTTP_11 | hyper::Version::HTTP_2
    ) || parts.uri.query().is_some()
        || headers.contains_key(header::CONTENT_ENCODING)
        || headers.contains_key(header::TRAILER)
    {
        return Err(Malformed);
    }
    if headers.contains_key(header::TRANSFER_ENCODING)
        && (headers.contains_key(header::CONTENT_LENGTH)
            || field(headers, "transfer-encoding")? != "chunked")
    {
        return Err(Malformed);
    }
    let length = if headers.contains_key(header::CONTENT_LENGTH) {
        let value = field(headers, "content-length")?;
        if !value.bytes().all(|b| b.is_ascii_digit()) {
            return Err(Malformed);
        }
        let bytes = value.parse::<u64>().map_err(|_| Malformed)?;
        if bytes > limit(action) as u64 {
            return Err(Failure::BodyLimit);
        }
        Some(bytes as usize)
    } else {
        None
    };
    if (matches!(action, Action::Transaction | Action::Query) || length.is_some_and(|n| n > 0))
        && field(headers, "content-type")? != "application/json"
    {
        return Err(Malformed);
    }
    let bearer = field(headers, "authorization")?
        .strip_prefix("Bearer ")
        .ok_or(Malformed)?;
    if bearer.is_empty() || bearer.contains([' ', ',', '\t']) {
        return Err(Malformed);
    }
    let mut ids = field(headers, "ahadb-target")?.split('/');
    let mut next = || positive(ids.next().ok_or(Malformed)?);
    let target = Target {
        database: next()?,
        branch: next()?,
        incarnation: next()?,
        generation: next()?,
    };
    if ids.next().is_some() {
        return Err(Malformed);
    }
    let (epoch, id) = field(headers, "ahadb-request")?
        .split_once('/')
        .ok_or(Malformed)?;
    Ok(Head {
        action,
        length,
        target,
        bearer,
        id: positive(id)?,
        epoch: positive(epoch)?,
        fingerprint: fingerprint(field(headers, "ahadb-fingerprint")?)?,
        timeout_ms: positive(field(headers, "ahadb-timeout-ms")?)?,
    })
}

pub(crate) async fn body(
    action: Action,
    mut incoming: Body,
    length: Option<usize>,
) -> Result<Box<[u8]>, Failure> {
    let ceiling = match action {
        Action::Transaction | Action::Query => length.unwrap_or(limit(action)),
        // A control without explicit framing remains an empty-body operation.
        Action::Lookup | Action::Cancel => length.unwrap_or(0),
    };
    let mut data = Vec::with_capacity(ceiling);
    let mut frames = 0;
    while let Some(frame) = incoming.frame().await {
        let chunk = frame
            .map_err(|_| Failure::Malformed)?
            .into_data()
            .map_err(|_| Failure::Malformed)?;
        frames += 1;
        if chunk.len() > limit(action) - data.len() || frames > 1024 {
            return Err(Failure::BodyLimit);
        }
        if chunk.len() > ceiling - data.len() {
            return Err(Failure::Malformed);
        }
        data.extend_from_slice(&chunk);
    }
    if length.is_some_and(|n| n != data.len())
        || (data.is_empty() && matches!(action, Action::Transaction | Action::Query))
    {
        return Err(Failure::Malformed);
    }
    Ok(data.into_boxed_slice())
}
