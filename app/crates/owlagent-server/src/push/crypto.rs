//! RFC 8291 record encryption and RFC 8292 application authentication.
use anyhow::{Result, anyhow, ensure};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD as B64};
use ring::{
    aead, agreement, hkdf,
    rand::SystemRandom,
    signature::{self, KeyPair as _},
};
use serde_json::json;
use std::path::Path;

pub(super) struct Vapid(signature::EcdsaKeyPair);
const SIGNING: &signature::EcdsaSigningAlgorithm = &signature::ECDSA_P256_SHA256_FIXED_SIGNING;
fn crypto_error(_: ring::error::Unspecified) -> anyhow::Error {
    anyhow!("Web Push cryptographic processing failed")
}

impl Vapid {
    pub fn load(root: &Path) -> Result<Self> {
        let path = root.join("auth/vapid.json");
        let random = SystemRandom::new();
        let pkcs8 = match crate::credentials::store::read::<String>(&path) {
            Ok(value) => B64.decode(value)?,
            Err(err)
                if err
                    .downcast_ref::<std::io::Error>()
                    .is_some_and(|e| e.kind() == std::io::ErrorKind::NotFound) =>
            {
                let bytes = signature::EcdsaKeyPair::generate_pkcs8(SIGNING, &random)
                    .map_err(crypto_error)?;
                crate::credentials::store::write(&path, &B64.encode(bytes.as_ref()))?;
                bytes.as_ref().to_vec()
            }
            Err(err) => return Err(err),
        };
        signature::EcdsaKeyPair::from_pkcs8(SIGNING, &pkcs8, &random)
            .map(Self)
            .map_err(|_| anyhow!("invalid VAPID key"))
    }
    pub fn public(&self) -> String {
        B64.encode(self.0.public_key().as_ref())
    }
    pub fn authorization(&self, audience: &str, subject: &str, now: i64) -> Result<String> {
        let header = B64.encode(br#"{"typ":"JWT","alg":"ES256"}"#);
        let claims = B64.encode(serde_json::to_vec(
            &json!({"aud":audience,"exp":now+3600,"sub":subject}),
        )?);
        let input = format!("{header}.{claims}");
        let signature = self
            .0
            .sign(&SystemRandom::new(), input.as_bytes())
            .map_err(crypto_error)?;
        Ok(format!(
            "vapid t={input}.{}, k={}",
            B64.encode(signature.as_ref()),
            self.public()
        ))
    }
}

pub(super) fn validate(p256dh: &[u8], auth: &[u8]) -> Result<()> {
    ensure!(
        p256dh.len() == 65 && p256dh[0] == 4 && auth.len() == 16,
        "invalid Web Push subscription keys"
    );
    let ephemeral =
        agreement::EphemeralPrivateKey::generate(&agreement::ECDH_P256, &SystemRandom::new())
            .map_err(crypto_error)?;
    agreement::agree_ephemeral(
        ephemeral,
        &agreement::UnparsedPublicKey::new(&agreement::ECDH_P256, p256dh),
        |_| (),
    )
    .map_err(crypto_error)
}

pub(super) fn encrypt(p256dh: &[u8], auth: &[u8], plaintext: &[u8]) -> Result<Vec<u8>> {
    let ephemeral =
        agreement::EphemeralPrivateKey::generate(&agreement::ECDH_P256, &SystemRandom::new())
            .map_err(crypto_error)?;
    let public = ephemeral.compute_public_key().map_err(crypto_error)?;
    let mut salt = [0; 16];
    getrandom::fill(&mut salt).map_err(|_| anyhow!("Web Push randomness unavailable"))?;
    agreement::agree_ephemeral(
        ephemeral,
        &agreement::UnparsedPublicKey::new(&agreement::ECDH_P256, p256dh),
        |shared| encrypt_record(p256dh, public.as_ref(), auth, &salt, shared, plaintext),
    )
    .map_err(crypto_error)?
}

struct Size(usize);
impl hkdf::KeyType for Size {
    fn len(&self) -> usize {
        self.0
    }
}
fn expand<const N: usize>(key: &hkdf::Prk, info: &[&[u8]]) -> Result<[u8; N]> {
    let mut bytes = [0; N];
    key.expand(info, Size(N))
        .and_then(|key| key.fill(&mut bytes))
        .map_err(crypto_error)?;
    Ok(bytes)
}
fn encrypt_record(
    ua: &[u8],
    server: &[u8],
    auth: &[u8],
    salt: &[u8; 16],
    shared: &[u8],
    plaintext: &[u8],
) -> Result<Vec<u8>> {
    const RECORD: u32 = 4096;
    ensure!(
        plaintext.len() <= 3993 && server.len() == 65,
        "Web Push message exceeds the record size"
    );
    let ikm = expand::<32>(
        &hkdf::Salt::new(hkdf::HKDF_SHA256, auth).extract(shared),
        &[b"WebPush: info\0", ua, server],
    )?;
    let key = hkdf::Salt::new(hkdf::HKDF_SHA256, salt).extract(&ikm);
    let cek = expand::<16>(&key, &[b"Content-Encoding: aes128gcm\0"])?;
    let nonce = expand::<12>(&key, &[b"Content-Encoding: nonce\0"])?;
    let mut body = Vec::with_capacity(plaintext.len() + 103);
    body.extend(salt);
    body.extend(RECORD.to_be_bytes());
    body.push(65);
    body.extend(server);
    let offset = body.len();
    body.extend(plaintext);
    body.push(2);
    let key = aead::LessSafeKey::new(
        aead::UnboundKey::new(&aead::AES_128_GCM, &cek).map_err(crypto_error)?,
    );
    let tag = key
        .seal_in_place_separate_tag(
            aead::Nonce::assume_unique_for_key(nonce),
            aead::Aad::empty(),
            &mut body[offset..],
        )
        .map_err(crypto_error)?;
    body.extend(tag.as_ref());
    Ok(body)
}

#[test]
fn rfc8291_single_record_interoperates() -> Result<()> {
    let ua = B64.decode(
        "BCVxsr7N_eNgVRqvHtD0zTZsEc6-VV-JvLexhqUzORcxaOzi6-AYWXvTBHm4bjyPjs7Vd8pZGH6SRpkNtoIAiw4",
    )?;
    let server = B64.decode(
        "BP4z9KsN6nGRTbVYI_c7VJSPQTBtkgcy27mlmlMoZIIgDll6e3vCYLocInmYWAmS6TlzAC8wEqKK6PBru3jl7A8",
    )?;
    let auth = B64.decode("BTBZMqHH6r4Tts7J_aSIgg")?;
    let salt = B64.decode("DGv6ra1nlYgDCS1FRnbzlw")?.try_into().unwrap();
    let shared = B64.decode("kyrL1jIIOHEzg3sM2ZWRHDRB62YACZhhSlknJ672kSs")?;
    let text = B64.decode("V2hlbiBJIGdyb3cgdXAsIEkgd2FudCB0byBiZSBhIHdhdGVybWVsb24")?;
    let body = encrypt_record(&ua, &server, &auth, &salt, &shared, &text)?;
    assert_eq!(
        B64.encode(&body[86..]),
        "8pfeW0KbunFT06SuDKoJH9Ql87S1QUrdirN6GcG7sFz1y1sqLgVi1VhjVkHsUoEsbI_0LpXMuGvnzQ"
    );
    validate(&ua, &auth)?;
    let mut invalid = [0; 65];
    invalid[0] = 4;
    assert!(validate(&invalid, &auth).is_err());
    Ok(())
}

#[test]
fn vapid_jwt_has_verified_fixed_signature_and_stable_public_key() -> Result<()> {
    let dir = tempfile::tempdir()?;
    crate::files::private_dir(&dir.path().join("auth"))?;
    let key = Vapid::load(dir.path())?;
    let auth = key.authorization("https://fcm.googleapis.com", "https://owlagent.local", 100)?;
    let (jwt, public) = auth
        .strip_prefix("vapid t=")
        .unwrap()
        .split_once(", k=")
        .unwrap();
    let (input, signature) = jwt.rsplit_once('.').unwrap();
    signature::UnparsedPublicKey::new(&signature::ECDSA_P256_SHA256_FIXED, B64.decode(public)?)
        .verify(input.as_bytes(), &B64.decode(signature)?)
        .map_err(crypto_error)?;
    let payload: serde_json::Value =
        serde_json::from_slice(&B64.decode(input.split_once('.').unwrap().1)?)?;
    assert_eq!(
        payload,
        json!({"aud":"https://fcm.googleapis.com","exp":3700,"sub":"https://owlagent.local"})
    );
    assert_eq!(Vapid::load(dir.path())?.public(), key.public());
    Ok(())
}
