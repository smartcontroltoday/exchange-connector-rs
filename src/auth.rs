//! API keys and request signatures.

use std::{env, fmt};

use aws_lc_rs::{hmac, signature::Ed25519KeyPair};
use base64::{Engine, engine::general_purpose::STANDARD};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use thiserror::Error;
use zeroize::{Zeroize, Zeroizing};

/// Environment variable with the API key.
pub const ENV_API_KEY: &str = "BINANCE_TESTNET_API_KEY";
/// Environment variable with the HMAC secret or the Ed25519 private key (PKCS#8 PEM).
pub const ENV_SECRET_KEY: &str = "BINANCE_TESTNET_SECRET_KEY";

/// The credentials cannot be used. The text never contains a key.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum CredentialsError {
    /// A variable is missing, empty or not valid Unicode.
    #[error("environment variable {0} is not set")]
    Missing(String),
    /// The API key contains characters that cannot be sent in a header.
    #[error("the API key must be visible ASCII text")]
    BadApiKey,
    /// The private key is in PEM form, but not an unencrypted Ed25519 key in PKCS#8.
    #[error("the PEM key is not an unencrypted Ed25519 key in PKCS#8 form (RSA is not supported)")]
    UnsupportedPem,
}

/// Text that must not appear in logs.
struct Secret(String);

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[redacted]")
    }
}

impl Drop for Secret {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}

/// How requests are signed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyType {
    /// HMAC-SHA-256 with a shared secret.
    Hmac,
    /// Ed25519 with a private key.
    Ed25519,
}

enum Signer {
    Hmac(hmac::Key),
    Ed25519(Ed25519KeyPair),
}

/// An API key with its signing key. `Debug` shows only the key type.
pub struct Credentials {
    api_key: Secret,
    signer: Signer,
}

impl fmt::Debug for Credentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Credentials")
            .field("api_key", &self.api_key)
            .field("key_type", &self.key_type())
            .finish_non_exhaustive()
    }
}

impl Credentials {
    /// Takes an API key and its secret. A secret in PEM form is read as an
    /// Ed25519 private key, anything else as an HMAC secret.
    ///
    /// # Errors
    /// Fails if a key is malformed; the error does not contain it.
    pub fn new(api_key: &str, secret: &str) -> Result<Self, CredentialsError> {
        let api_key = api_key.trim();
        if api_key.is_empty() || !api_key.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(CredentialsError::BadApiKey);
        }
        let secret = secret.trim();
        let signer = if secret.contains("-----BEGIN") {
            Signer::Ed25519(ed25519_from_pem(secret).ok_or(CredentialsError::UnsupportedPem)?)
        } else {
            Signer::Hmac(hmac::Key::new(hmac::HMAC_SHA256, secret.as_bytes()))
        };
        Ok(Self { api_key: Secret(api_key.to_owned()), signer })
    }

    /// Reads [`ENV_API_KEY`] and [`ENV_SECRET_KEY`].
    ///
    /// # Errors
    /// Fails if a variable is missing or malformed.
    pub fn from_env() -> Result<Self, CredentialsError> {
        Self::from_env_names(ENV_API_KEY, ENV_SECRET_KEY)
    }

    /// Reads the keys from variables with other names.
    ///
    /// # Errors
    /// Fails if a variable is missing or malformed.
    pub fn from_env_names(api_key: &str, secret: &str) -> Result<Self, CredentialsError> {
        let read = |name: &str| match env::var(name) {
            Ok(value) if !value.trim().is_empty() => Ok(Zeroizing::new(value)),
            _ => Err(CredentialsError::Missing(name.to_owned())),
        };
        Self::new(&read(api_key)?, &read(secret)?)
    }

    /// The kind of signing key.
    #[must_use]
    pub fn key_type(&self) -> KeyType {
        match self.signer {
            Signer::Hmac(_) => KeyType::Hmac,
            Signer::Ed25519(_) => KeyType::Ed25519,
        }
    }

    pub(crate) fn api_key(&self) -> &str {
        &self.api_key.0
    }

    /// Hex for HMAC, base64 for Ed25519, as the API expects.
    pub(crate) fn sign(&self, payload: &str) -> String {
        match &self.signer {
            Signer::Hmac(key) => {
                let tag = hmac::sign(key, payload.as_bytes());
                tag.as_ref().iter().map(|byte| format!("{byte:02x}")).collect()
            }
            Signer::Ed25519(key) => STANDARD.encode(key.sign(payload.as_bytes())),
        }
    }

    /// The query string of a signed REST request.
    pub(crate) fn signed_query(&self, params: &[(&str, String)]) -> String {
        let payload = query_string(params);
        let signature = self.sign(&payload);
        format!("{payload}&signature={}", encode(&signature))
    }

    /// Parameters of a signed WebSocket API request: sorted by name and not
    /// percent-encoded before signing, unlike REST.
    pub(crate) fn signed_ws_params(
        &self,
        mut params: Vec<(&'static str, serde_json::Value)>,
    ) -> serde_json::Map<String, serde_json::Value> {
        params.push(("apiKey", self.api_key().into()));
        params.sort_by_key(|(name, _)| *name);
        let payload = params
            .iter()
            .map(|(name, value)| match value {
                serde_json::Value::String(text) => format!("{name}={text}"),
                other => format!("{name}={other}"),
            })
            .collect::<Vec<_>>()
            .join("&");
        params.push(("signature", self.sign(&payload).into()));
        params.into_iter().map(|(name, value)| (name.to_owned(), value)).collect()
    }
}

fn ed25519_from_pem(pem: &str) -> Option<Ed25519KeyPair> {
    // Line breaks are often written as \n in environment variables.
    let pem = Zeroizing::new(pem.replace("\\n", "\n"));
    let body =
        pem.split_once("-----BEGIN PRIVATE KEY-----")?.1.split_once("-----END PRIVATE KEY-----")?.0;
    let body: Zeroizing<String> =
        Zeroizing::new(body.chars().filter(|c| !c.is_whitespace()).collect());
    let der = Zeroizing::new(STANDARD.decode(body.as_bytes()).ok()?);
    // "maybe unchecked": OpenSSL writes keys without the public half.
    Ed25519KeyPair::from_pkcs8_maybe_unchecked(&der).ok()
}

/// RFC 3986 unreserved characters stay as they are.
const RESERVED: &AsciiSet = &NON_ALPHANUMERIC.remove(b'-').remove(b'_').remove(b'.').remove(b'~');

pub(crate) fn encode(value: &str) -> String {
    utf8_percent_encode(value, RESERVED).to_string()
}

pub(crate) fn query_string(params: &[(&str, String)]) -> String {
    params
        .iter()
        .map(|(name, value)| format!("{name}={}", encode(value)))
        .collect::<Vec<_>>()
        .join("&")
}

#[cfg(test)]
mod tests {
    use aws_lc_rs::signature::{ED25519, KeyPair, UnparsedPublicKey};

    use super::*;

    // Example keys from the Binance documentation ("SIGNED Endpoint Examples"), not real ones.
    const DOC_API_KEY: &str = "vmPUZE6mv9SD5VNHk4HlWFsOr6aKE2zvsw0MuIgwCIPy6utIco14y7Ju91duEh8A"; // gitleaks:allow
    const DOC_SECRET: &str = "NhqPtmdSJYdKjVHjA7PZj4Mge3R5YNiP1e3UZjInClVN65XAbvqqM6A7H5fATj0j"; // gitleaks:allow

    fn doc_credentials() -> Credentials {
        Credentials::new(DOC_API_KEY, DOC_SECRET).unwrap()
    }

    fn doc_order(symbol: &str) -> Vec<(&'static str, String)> {
        vec![
            ("symbol", symbol.into()),
            ("side", "BUY".into()),
            ("type", "LIMIT".into()),
            ("timeInForce", "GTC".into()),
            ("quantity", "1".into()),
            ("price", "0.1".into()),
            ("recvWindow", "5000".into()),
            ("timestamp", "1499827319559".into()),
        ]
    }

    /// rest-api.md, "SIGNED Endpoint Examples for POST /api/v3/order", HMAC keys.
    #[test]
    fn rest_signature_matches_the_documentation() {
        assert_eq!(
            doc_credentials().signed_query(&doc_order("LTCBTC")),
            "symbol=LTCBTC&side=BUY&type=LIMIT&timeInForce=GTC&quantity=1&price=0.1\
             &recvWindow=5000&timestamp=1499827319559\
             &signature=c8db56825ae71d6d79447849e617115f4a920fa2acdcab2b053c4b2838bd6b71"
        );
    }

    /// The same section, symbol name in full-width digits: encode first, then sign.
    #[test]
    fn rest_signature_with_non_ascii_symbol_matches_the_documentation() {
        let symbol = "\u{ff11}\u{ff12}\u{ff13}\u{ff14}\u{ff15}\u{ff16}";
        let query = doc_credentials().signed_query(&doc_order(symbol));
        assert!(query.starts_with(
            "symbol=%EF%BC%91%EF%BC%92%EF%BC%93%EF%BC%94%EF%BC%95%EF%BC%96&side=BUY&"
        ));
        assert!(query.ends_with(
            "&signature=e1353ec6b14d888f1164ae9af8228a3dbd508bc82eb867db8ab6046442f33ef3"
        ));
    }

    fn doc_ws_order(symbol: &str, side: &str, price: &str, quantity: &str, window: u32) -> String {
        let params = doc_credentials().signed_ws_params(vec![
            ("symbol", symbol.into()),
            ("side", side.into()),
            ("type", "LIMIT".into()),
            ("timeInForce", "GTC".into()),
            ("quantity", quantity.into()),
            ("price", price.into()),
            ("recvWindow", window.into()),
            ("timestamp", 1_645_423_376_532_u64.into()),
        ]);
        params["signature"].as_str().unwrap().to_owned()
    }

    /// web-socket-api.md, "SIGNED request example (HMAC)", both examples.
    #[test]
    fn websocket_signature_matches_the_documentation() {
        assert_eq!(
            doc_ws_order("BTCUSDT", "SELL", "52000.00", "0.01000000", 100),
            "aa1b5712c094bc4e57c05a1a5c1fd8d88dcd628338ea863fec7b88e59fe2db24"
        );
        let symbol = "\u{ff11}\u{ff12}\u{ff13}\u{ff14}\u{ff15}\u{ff16}";
        assert_eq!(
            doc_ws_order(symbol, "BUY", "0.10000000", "1.00000000", 5000),
            "b33892ae8e687c939f4468c6268ddd4c40ac1af18ad19a064864c47bae0752cd"
        );
    }

    fn pem(der: &[u8], line_break: &str) -> String {
        let begin = ["-----BEGIN", "PRIVATE KEY-----"].join(" ");
        let end = ["-----END", "PRIVATE KEY-----"].join(" ");
        format!("{begin}{line_break}{}{line_break}{end}{line_break}", STANDARD.encode(der))
    }

    /// Binance prints no usable Ed25519 vector (its example is an RSA signature), so this uses
    /// RFC 8032, 7.1, test 1, in the DER form that `openssl genpkey` writes.
    #[test]
    fn ed25519_signature_matches_rfc_8032() {
        let hex = |text: &str| -> Vec<u8> {
            (0..text.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
                .collect()
        };
        let mut der = hex("302e020100300506032b657004220420");
        der.extend(hex("9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60"));
        for line_break in ["\n", "\\n"] {
            let credentials = Credentials::new("key", &pem(&der, line_break)).unwrap();
            assert_eq!(credentials.key_type(), KeyType::Ed25519);
            assert_eq!(
                STANDARD.decode(credentials.sign("")).unwrap(),
                hex("e5564300c360ac729086e2cc806e828a84877f1eb8e5d974d873e06522490155\
                     5fb8821590a33bacc61e39701cf9b46bd25bf5f0595bbe24655141438e7a100b")
            );
        }
    }

    #[test]
    fn ed25519_signature_is_percent_encoded_after_signing() {
        let der = Ed25519KeyPair::generate_pkcs8(&aws_lc_rs::rand::SystemRandom::new()).unwrap();
        let credentials = Credentials::new("key", &pem(der.as_ref(), "\n")).unwrap();
        let query = credentials.signed_query(&doc_order("BTCUSDT"));
        let (payload, signature) = query.split_once("&signature=").unwrap();
        assert!(!signature.contains(['+', '/', '=']));
        let raw = percent_encoding::percent_decode_str(signature).collect::<Vec<u8>>();
        let pair = Ed25519KeyPair::from_pkcs8(der.as_ref()).unwrap();
        UnparsedPublicKey::new(&ED25519, pair.public_key().as_ref())
            .verify(payload.as_bytes(), &STANDARD.decode(raw).unwrap())
            .unwrap();
    }

    #[test]
    fn debug_output_and_errors_never_show_a_key() {
        let shown = format!("{:?}", doc_credentials());
        assert_eq!(shown, "Credentials { api_key: [redacted], key_type: Hmac, .. }");
        let bad = pem(b"SENSITIVE", "\n").replace("PRIVATE", "RSA PRIVATE");
        for error in [
            Credentials::new("SENSITIVE KEY", "x").unwrap_err(),
            Credentials::new("key", &bad).unwrap_err(),
            Credentials::new("key", &pem(b"SENSITIVE", "\n")).unwrap_err(),
        ] {
            let text = format!("{error} {error:?}");
            assert!(!text.contains("SENSITIVE") && !text.contains("U0VOU0"), "{text}");
        }
    }

    #[test]
    fn missing_variables_are_named() {
        let error = Credentials::from_env_names("NO_SUCH_VARIABLE_1", "NO_SUCH_VARIABLE_2");
        assert_eq!(error.unwrap_err(), CredentialsError::Missing("NO_SUCH_VARIABLE_1".into()));
    }
}
