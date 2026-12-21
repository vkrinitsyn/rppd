// Copyright (c) 2024 Vladimir Krinitsyn (DBinvent.com)
//! [jwt] A JWT checked against the issuers the embedder names (YT global 2.11: a cell's join is
//! approved by a function when its user's token from `yt-global-id` verifies) - one Rust API; the
//! sandbox's `JWT.verify(token[, audience])` (monty_svc.rs) calls it, since Monty has no packages.
//!
//! A token verifies when:
//! - its `iss` is an issuer of `RppdConfig::jwt_issuers`, and its signature verifies with one of
//!   that issuer's keys (its JWKS, as the embedder hands it; a `kid` picks the key) - EdDSA
//!   (Ed25519) only, as Better Auth signs by default; any other `alg` is refused;
//! - `exp` is there and not passed, `nbf` (when there) passed - 30 s of clock skew either way;
//!   each a number of seconds (a fraction cut off);
//! - `aud` (a string or a list) holds the audience asked for, or the issuer's when none is asked;
//!   with neither, it is refused: a token for any audience is no proof for this one.
//!
//! Its claims come back; anything else is the reason it does not verify.

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde_json::{Map, Value};

use crate::arg_config::JwtIssuer;

/// the clock skew taken on `exp` and `nbf`, seconds
const SKEW: i64 = 30;

/// Why a token does not verify: malformed (`Malformed`) or not proven (`Refused`)
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum JwtError {
    Malformed(String),
    Refused(String),
}

impl std::fmt::Display for JwtError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            JwtError::Malformed(m) | JwtError::Refused(m) => f.write_str(m),
        }
    }
}

fn part(text: &str) -> Result<Vec<u8>, JwtError> {
    URL_SAFE_NO_PAD.decode(text.trim_end_matches('=')).map_err(|_| JwtError::Malformed(tr!("jwt.malformed")))
}

fn object(bytes: &[u8]) -> Result<Map<String, Value>, JwtError> {
    match serde_json::from_slice::<Value>(bytes) {
        Ok(Value::Object(m)) => Ok(m),
        _ => Err(JwtError::Malformed(tr!("jwt.malformed"))),
    }
}

/// The Ed25519 keys of a JWKS, each with its `kid` (empty when it has none)
fn ed25519_keys(jwks: &str) -> Vec<(String, ed25519_dalek::VerifyingKey)> {
    let Ok(Value::Object(set)) = serde_json::from_str::<Value>(jwks) else { return vec![] };
    let Some(Value::Array(keys)) = set.get("keys") else { return vec![] };
    keys.iter().filter_map(|k| {
        let s = |n: &str| k.get(n).and_then(Value::as_str);
        if s("kty") != Some("OKP") || s("crv") != Some("Ed25519") {
            return None;
        }
        let x: [u8; 32] = URL_SAFE_NO_PAD.decode(s("x")?).ok()?.try_into().ok()?;
        let key = ed25519_dalek::VerifyingKey::from_bytes(&x).ok()?;
        Some((s("kid").unwrap_or_default().to_string(), key))
    }).collect()
}

/// A NumericDate (RFC 7519): seconds, an integer or not - a fraction cut off; a string is none
fn numeric_date(v: &Value) -> Option<i64> {
    v.as_i64().or_else(|| v.as_f64().filter(|f| f.is_finite()).map(|f| f as i64))
}

/// `aud` - a string or a list of them - holds `want`
fn has_audience(aud: Option<&Value>, want: &str) -> bool {
    match aud {
        Some(Value::String(a)) => a == want,
        Some(Value::Array(list)) => list.iter().any(|a| a.as_str() == Some(want)),
        _ => false,
    }
}

/// `token` checked against `issuers` at `now` (seconds since 1970), for `audience` or the
/// issuer's own: its claims, or why it does not verify
pub(crate) fn verify(token: &str, issuers: &[JwtIssuer], audience: Option<&str>, now: i64) -> Result<Map<String, Value>, JwtError> {
    let mut parts = token.trim().split('.');
    let (Some(h), Some(p), Some(sig), None) = (parts.next(), parts.next(), parts.next(), parts.next()) else {
        return Err(JwtError::Malformed(tr!("jwt.malformed")));
    };
    let header = object(&part(h)?)?;
    let claims = object(&part(p)?)?;
    let alg = header.get("alg").and_then(Value::as_str).unwrap_or_default();
    if alg != "EdDSA" {
        return Err(JwtError::Refused(tr!("jwt.alg", alg = alg)));
    }
    let iss = claims.get("iss").and_then(Value::as_str).unwrap_or_default();
    let named: Vec<&JwtIssuer> = issuers.iter().filter(|i| !i.issuer.is_empty() && i.issuer == iss).collect();
    if named.is_empty() {
        return Err(JwtError::Refused(tr!("jwt.issuer", iss = iss)));
    }
    let sig: [u8; 64] = part(sig)?.try_into().map_err(|_| JwtError::Malformed(tr!("jwt.malformed")))?;
    let sig = ed25519_dalek::Signature::from_bytes(&sig);
    let kid = header.get("kid").and_then(Value::as_str);
    let signed = format!("{h}.{p}");
    // the issuer whose key verifies it - an issuer named twice, each entry's keys tried
    let Some(issuer) = named.into_iter().find(|i| ed25519_keys(&i.jwks).iter()
        .filter(|(k, _)| kid.is_none_or(|want| k == want))
        .any(|(_, key)| key.verify_strict(signed.as_bytes(), &sig).is_ok())) else {
        return Err(JwtError::Refused(tr!("jwt.signature", iss = iss)));
    };
    match claims.get("exp").and_then(numeric_date) {
        Some(exp) if exp.saturating_add(SKEW) > now => {}
        Some(_) => return Err(JwtError::Refused(tr!("jwt.expired"))),
        None => return Err(JwtError::Refused(tr!("jwt.no_exp"))),
    }
    if let Some(nbf) = claims.get("nbf") {
        match numeric_date(nbf) {
            Some(nbf) if nbf.saturating_sub(SKEW) <= now => {}
            _ => return Err(JwtError::Refused(tr!("jwt.not_yet"))),
        }
    }
    let want = audience.filter(|a| !a.is_empty()).unwrap_or(issuer.audience.as_str());
    if want.is_empty() {
        return Err(JwtError::Refused(tr!("jwt.no_audience", iss = iss)));
    }
    if !has_audience(claims.get("aud"), want) {
        return Err(JwtError::Refused(tr!("jwt.audience", aud = want)));
    }
    Ok(claims)
}

#[cfg(test)]
#[path = "jwt_test.rs"]
mod tests;
