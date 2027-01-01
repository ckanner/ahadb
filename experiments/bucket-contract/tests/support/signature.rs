//! Independent wire oracle. No production signer or provider library here.
//! Uses only the deliberately public, synthetic loopback identity.
use super::{Cloud, Message};
use hmac::{Hmac, KeyInit, Mac};
use sha2::{Digest, Sha256};

fn mac(key: &[u8], message: &str) -> [u8; 32] {
    let mut value = Hmac::<Sha256>::new_from_slice(key).unwrap();
    value.update(message.as_bytes());
    value.finalize().into_bytes().into()
}
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
fn hash(bytes: &[u8]) -> String {
    hex(&Sha256::digest(bytes))
}

pub(super) fn verify(message: &Message, provider: Cloud, host: &str) {
    let (algorithm, region, service, end, prefix, secret) = match provider {
        Cloud::Aws => (
            "AWS4-HMAC-SHA256",
            "us-west-2",
            "s3",
            "aws4_request",
            "amz",
            "AWS4local-only",
        ),
        Cloud::Tos => (
            "TOS4-HMAC-SHA256",
            "cn-beijing",
            "tos",
            "request",
            "tos",
            "local-only",
        ),
    };
    let h = &message.headers;
    assert_eq!(h["host"], host);
    assert!(!h.contains_key("accept-encoding"));
    assert!(
        !h.contains_key("content-type"),
        "TOS requires signing any Content-Type"
    );
    assert!(!message.path.contains('?'));
    assert_eq!(h[&format!("x-{prefix}-security-token")], "contract");
    let body = hash(&message.body);
    assert_eq!(h[&format!("x-{prefix}-content-sha256")], body);
    let date = &h[&format!("x-{prefix}-date")];
    assert_eq!(date.len(), 16);
    assert!(date.ends_with('Z'));
    let day = &date[..8];
    let mut signed = vec![
        "host".to_string(),
        format!("x-{prefix}-date"),
        format!("x-{prefix}-security-token"),
        format!("x-{prefix}-content-sha256"),
    ];
    if message.verb == "PUT" {
        assert_eq!(h["if-none-match"], "*");
        assert_eq!(h[&format!("x-{prefix}-storage-class")], "STANDARD");
        assert!(!h.contains_key("if-match"));
        signed.extend(["if-none-match".into(), format!("x-{prefix}-storage-class")]);
    } else {
        assert_eq!(message.verb, "GET");
        assert!(message.body.is_empty());
        assert!(!h.contains_key("range") && !h.contains_key("if-none-match"));
    }
    if provider == Cloud::Aws {
        assert_eq!(h["x-amz-expected-bucket-owner"], "123456789012");
        signed.push("x-amz-expected-bucket-owner".into());
    }
    signed.sort();
    for name in h.keys() {
        if name.starts_with("x-amz-") || name.starts_with("x-tos-") {
            assert!(signed.contains(name), "unexpected provider header")
        }
    }
    let lines = signed
        .iter()
        .map(|name| format!("{name}:{}", h[name]))
        .collect::<Vec<_>>()
        .join("\n");
    let names = signed.join(";");
    let canonical = [
        message.verb.as_str(),
        message.path.as_str(),
        "",
        &lines,
        "",
        &names,
        &body,
    ]
    .join("\n");
    let scope = [day, region, service, end].join("/");
    let proof = [algorithm, date, &scope, &hash(canonical.as_bytes())].join("\n");
    let mut k = secret.as_bytes().to_vec();
    for part in [day, region, service, end] {
        k = mac(&k, part).to_vec()
    }
    let signature = hex(&mac(&k, &proof));
    let auth = h["authorization"].replace(", ", ",");
    let expected = format!(
        "{algorithm} Credential=synthetic/{scope},SignedHeaders={names},Signature={signature}"
    );
    assert!(
        auth == expected,
        "wire signature did not match the independent oracle"
    );
}
