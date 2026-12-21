// Copyright (c) 2024 Vladimir Krinitsyn (DBinvent.com)
use super::*;
use ed25519_dalek::{Signer, SigningKey};

const NOW: i64 = 1_800_000_000;
const ISS: &str = "https://id.example.test";

fn key(seed: u8) -> SigningKey {
    SigningKey::from_bytes(&[seed; 32])
}

fn b64(bytes: &[u8]) -> String {
    URL_SAFE_NO_PAD.encode(bytes)
}

fn jwks(keys: &[(&str, &SigningKey)]) -> String {
    let keys: Vec<Value> = keys.iter().map(|(kid, k)| serde_json::json!({
        "kty": "OKP", "crv": "Ed25519", "kid": kid, "x": b64(k.verifying_key().as_bytes()) })).collect();
    serde_json::json!({ "keys": keys }).to_string()
}

fn token(k: &SigningKey, header: Value, claims: Value) -> String {
    let signed = format!("{}.{}", b64(header.to_string().as_bytes()), b64(claims.to_string().as_bytes()));
    format!("{}.{}", signed, b64(&k.sign(signed.as_bytes()).to_bytes()))
}

fn claims() -> Value {
    serde_json::json!({ "iss": ISS, "sub": "u1", "org": "t1", "aud": "yt-mt", "exp": NOW + 600 })
}

fn header(kid: &str) -> Value {
    serde_json::json!({ "alg": "EdDSA", "kid": kid })
}

fn issuers(k: &SigningKey) -> Vec<JwtIssuer> {
    vec![JwtIssuer { issuer: ISS.into(), audience: "yt-mt".into(), jwks: jwks(&[("old", &key(9)), ("k1", k)]) }]
}

fn refused(r: Result<Map<String, Value>, JwtError>, code: &str) {
    match r {
        Err(JwtError::Refused(m)) => assert!(m.contains(code), "{m}"),
        other => panic!("{code}: {other:?}"),
    }
}

#[test]
fn a_token_signed_by_the_issuer_s_key_verifies_and_gives_its_claims() {
    let k = key(1);
    let c = verify(&token(&k, header("k1"), claims()), &issuers(&k), None, NOW).unwrap();
    assert_eq!((c["sub"].as_str(), c["org"].as_str()), (Some("u1"), Some("t1")));
    let no_kid = token(&k, serde_json::json!({ "alg": "EdDSA" }), claims());
    assert!(verify(&no_kid, &issuers(&k), None, NOW).is_ok(), "no kid: each key tried");
    let listed = token(&k, header("k1"), serde_json::json!({ "iss": ISS, "aud": ["x", "yt-mt"], "exp": NOW + 1 }));
    assert!(verify(&listed, &issuers(&k), None, NOW).is_ok(), "aud a list holding it");
}

#[test]
fn another_key_another_kid_or_a_changed_claim_does_not_verify() {
    let k = key(1);
    refused(verify(&token(&key(2), header("k1"), claims()), &issuers(&k), None, NOW), "RPPD-E203");
    refused(verify(&token(&k, header("old"), claims()), &issuers(&k), None, NOW), "RPPD-E203");
    let t = token(&k, header("k1"), claims());
    let mut parts: Vec<&str> = t.split('.').collect();
    let forged = b64(serde_json::json!({ "iss": ISS, "sub": "admin", "aud": "yt-mt", "exp": NOW + 600 }).to_string().as_bytes());
    parts[1] = &forged;
    refused(verify(&parts.join("."), &issuers(&k), None, NOW), "RPPD-E203");
}

#[test]
fn only_eddsa_and_only_a_configured_issuer() {
    let k = key(1);
    refused(verify(&token(&k, serde_json::json!({ "alg": "HS256" }), claims()), &issuers(&k), None, NOW), "RPPD-E201");
    refused(verify(&token(&k, serde_json::json!({ "alg": "none" }), claims()), &issuers(&k), None, NOW), "RPPD-E201");
    let other = serde_json::json!({ "iss": "https://evil.test", "aud": "yt-mt", "exp": NOW + 600 });
    refused(verify(&token(&k, header("k1"), other), &issuers(&k), None, NOW), "RPPD-E202");
    refused(verify(&token(&k, header("k1"), claims()), &[], None, NOW), "RPPD-E202");
}

#[test]
fn time_and_audience_are_checked() {
    let k = key(1);
    let at = |exp: i64| serde_json::json!({ "iss": ISS, "aud": "yt-mt", "exp": exp });
    refused(verify(&token(&k, header("k1"), at(NOW - 31)), &issuers(&k), None, NOW), "RPPD-E204");
    assert!(verify(&token(&k, header("k1"), at(NOW - 10)), &issuers(&k), None, NOW).is_ok(), "within the skew");
    refused(verify(&token(&k, header("k1"), serde_json::json!({ "iss": ISS, "aud": "yt-mt" })), &issuers(&k), None, NOW), "RPPD-E205");
    let later = serde_json::json!({ "iss": ISS, "aud": "yt-mt", "exp": NOW + 900, "nbf": NOW + 300 });
    refused(verify(&token(&k, header("k1"), later), &issuers(&k), None, NOW), "RPPD-E206");
    refused(verify(&token(&k, header("k1"), claims()), &issuers(&k), Some("another"), NOW), "RPPD-E208");
    assert!(verify(&token(&k, header("k1"), claims()), &issuers(&k), Some("yt-mt"), NOW).is_ok());
    let mut no_aud = issuers(&k);
    no_aud[0].audience = String::new();
    refused(verify(&token(&k, header("k1"), claims()), &no_aud, None, NOW), "RPPD-E207");
    assert!(verify(&token(&k, header("k1"), claims()), &no_aud, Some("yt-mt"), NOW).is_ok());
}

#[test]
fn a_malformed_token_or_keys_is_said_so() {
    let k = key(1);
    for bad in ["", "a.b", "a.b.c.d", "!!.@@.##", "e30.e30.AAAA"] {
        let r = verify(bad, &issuers(&k), None, NOW);
        assert!(r.is_err(), "{bad}");
    }
    assert!(matches!(verify("e30.e30", &issuers(&k), None, NOW), Err(JwtError::Malformed(_))));
    let mut junk = issuers(&k);
    junk[0].jwks = "{not json".into();
    refused(verify(&token(&k, header("k1"), claims()), &junk, None, NOW), "RPPD-E203");
    assert!(ed25519_keys(r#"{"keys":[{"kty":"RSA","n":"x"},{"kty":"OKP","crv":"X25519","x":"AA"},{"kty":"OKP","crv":"Ed25519","x":"short"}]}"#).is_empty());
    assert_eq!(JwtError::Refused("m".into()).to_string(), "m");
}

#[test]
fn a_fractional_or_extreme_time_is_read_and_a_string_is_none() {
    let k = key(1);
    let c = |exp: Value| serde_json::json!({ "iss": ISS, "aud": "yt-mt", "exp": exp });
    assert!(verify(&token(&k, header("k1"), c(serde_json::json!((NOW + 60) as f64 + 0.5))), &issuers(&k), None, NOW).is_ok(), "a fraction");
    refused(verify(&token(&k, header("k1"), c(serde_json::json!("1999999999"))), &issuers(&k), None, NOW), "RPPD-E205");
    assert!(verify(&token(&k, header("k1"), c(serde_json::json!(i64::MAX))), &issuers(&k), None, NOW).is_ok(), "no overflow");
    let min_nbf = serde_json::json!({ "iss": ISS, "aud": "yt-mt", "exp": NOW + 60, "nbf": i64::MIN });
    assert!(verify(&token(&k, header("k1"), min_nbf), &issuers(&k), None, NOW).is_ok(), "no overflow");
}

#[test]
fn an_issuer_named_twice_has_each_entry_s_keys_tried() {
    let (old, new) = (key(4), key(5));
    let two = vec![
        JwtIssuer { issuer: ISS.into(), audience: "first".into(), jwks: jwks(&[("o", &old)]) },
        JwtIssuer { issuer: ISS.into(), audience: "yt-mt".into(), jwks: jwks(&[("n", &new)]) },
    ];
    let c = verify(&token(&new, header("n"), claims()), &two, None, NOW).unwrap();
    assert_eq!(c["sub"].as_str(), Some("u1"), "the second entry's key, and its audience");
    refused(verify(&token(&old, header("o"), claims()), &two, None, NOW), "RPPD-E208");
}

/// a token of yt-global-id (Better Auth 1.7.31: EdDSA, `typ` at+jwt, `aud` a list, `org` and `role` from its
/// claims hook, `cnf.jkt`) verifies at its own time and gives those claims; another audience is refused.
/// The fixture is the one yt-core's door test reads, made by dbinvent-bo's id/test/door-fixture.mjs
#[test]
fn a_better_auth_token_verifies() {
    let f: Value = serde_json::from_str(include_str!("testdata/better-auth.json")).unwrap();
    let s = |k: &str| f[k].as_str().unwrap().to_string();
    let at = f["iat"].as_i64().unwrap() + 1;
    let mine = vec![JwtIssuer { issuer: s("issuer"), audience: s("audience"), jwks: f["jwks"].to_string() }];
    let c = verify(&s("access_token"), &mine, None, at).unwrap();
    assert_eq!((c["sub"].as_str(), c["org"].as_str(), c["role"].as_str()), (Some(s("sub").as_str()), Some(s("org").as_str()), Some("owner")));
    assert_eq!(c["cnf"]["jkt"].as_str(), Some(s("jkt").as_str()));
    let other = vec![JwtIssuer { audience: "https://m2.example.com".into(), ..mine[0].clone() }];
    assert!(verify(&s("access_token"), &other, None, at).is_err(), "another audience: refused");
}
