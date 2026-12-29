//! ID tokens are accepted only from the direct token channel. OIDC discovery never selects an algorithm outside this list.
use super::protocol::{Identity, Result, now, required};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD as B64};
use ring::signature::{self, RsaPublicKeyComponents, UnparsedPublicKey};
use serde_json::Value;

fn decode(s: &str) -> Result<Vec<u8>> {
    B64.decode(s).map_err(|_| Identity)
}
fn json(s: &str) -> Result<Value> {
    crate::discovery::object(&decode(s)?).map_err(|_| Identity)
}
pub(super) fn payload(token: &str) -> Result<Value> {
    let mut pieces = token.split('.');
    let (Some(_), Some(body), Some(_), None) =
        (pieces.next(), pieces.next(), pieces.next(), pieces.next())
    else {
        return Err(Identity);
    };
    json(body)
}
pub(super) fn subject(
    claims: &Value,
    issuers: &[&str],
    client: &str,
    nonce: Option<&str>,
) -> Result<String> {
    let audience = &claims["aud"];
    let valid_aud = audience == client
        || audience
            .as_array()
            .is_some_and(|ids| ids.iter().any(|id| id == client));
    if !issuers.contains(&required(claims, "iss")?)
        || !valid_aud
        || claims.get("azp").is_some_and(|id| id != client)
        || claims["exp"].as_u64().is_none_or(|t| t <= now())
        || nonce.is_some_and(|value| claims["nonce"] != value)
    {
        return Err(Identity);
    }
    Ok(required(claims, "sub")?.into())
}

pub(super) fn verify(token: &str, jwks: &Value, algorithms: &[&str]) -> Result<Value> {
    let (input, sig) = token.rsplit_once('.').ok_or(Identity)?;
    let header = json(input.split_once('.').ok_or(Identity)?.0)?;
    let alg = required(&header, "alg")?;
    let kid = required(&header, "kid")?;
    if header.get("crit").is_some() || !algorithms.contains(&alg) {
        return Err(Identity);
    }
    let mut keys = jwks["keys"]
        .as_array()
        .ok_or(Identity)?
        .iter()
        .filter(|key| key["kid"] == kid);
    let key = keys.next().ok_or(Identity)?;
    if keys.next().is_some()
        || key.get("alg").is_some_and(|a| a != alg)
        || key.get("use").is_some_and(|u| u != "sig")
        || key.get("key_ops").is_some_and(|ops| {
            ops.as_array()
                .is_none_or(|ops| !ops.iter().any(|op| op == "verify"))
        })
    {
        return Err(Identity);
    }
    let bytes = |name| decode(required(key, name)?);
    let sig = decode(sig)?;
    match (alg, required(key, "kty")?) {
        ("RS256", "RSA") => RsaPublicKeyComponents {
            n: bytes("n")?,
            e: bytes("e")?,
        }
        .verify(
            &signature::RSA_PKCS1_2048_8192_SHA256,
            input.as_bytes(),
            &sig,
        ),
        ("ES256" | "ES384", "EC") => {
            let (algorithm, curve, n) = if alg == "ES256" {
                (&signature::ECDSA_P256_SHA256_FIXED, "P-256", 32)
            } else {
                (&signature::ECDSA_P384_SHA384_FIXED, "P-384", 48)
            };
            let (x, y) = (bytes("x")?, bytes("y")?);
            if key["crv"] != curve || x.len() != n || y.len() != n {
                return Err(Identity);
            }
            UnparsedPublicKey::new(algorithm, [vec![4], x, y].concat())
                .verify(input.as_bytes(), &sig)
        }
        _ => return Err(Identity),
    }
    .map_err(|_| Identity)?;
    payload(token)
}
