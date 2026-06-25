use std::error::Error;
use std::fmt;

use aes_gcm::aead::{Aead, KeyInit, Payload};
use aes_gcm::{Aes256Gcm, Nonce as AesNonce};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use chacha20poly1305::{XChaCha20Poly1305, XNonce};
use rand_core::{OsRng, RngCore};
use serde::{Deserialize, Serialize};

const KEY_PREFIX: &str = "RUSTDB-LOCAL-KEY-v1";
const KEY_LEN: usize = 32;
const ENVELOPE_VERSION: u8 = 1;
const ENVELOPE_MARKER: &str = "rustdb_encryption";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EncryptionAlgorithm {
    XChaCha20Poly1305,
    Aes256Gcm,
}

impl EncryptionAlgorithm {
    pub fn name(self) -> &'static str {
        match self {
            Self::XChaCha20Poly1305 => "XChaCha20Poly1305",
            Self::Aes256Gcm => "AES-256-GCM",
        }
    }

    pub fn key_file_name(self) -> &'static str {
        match self {
            Self::XChaCha20Poly1305 => "xchacha20poly1305",
            Self::Aes256Gcm => "aes-256-gcm",
        }
    }

    fn nonce_len(self) -> usize {
        match self {
            Self::XChaCha20Poly1305 => 24,
            Self::Aes256Gcm => 12,
        }
    }

    fn parse(value: &str) -> Result<Self, CryptoError> {
        match value.trim().to_ascii_lowercase().as_str() {
            "xchacha20poly1305" | "xchacha20-poly1305" | "xchacha20-poly1305-ietf" => {
                Ok(Self::XChaCha20Poly1305)
            }
            "aes-256-gcm" | "aes256gcm" | "aes256-gcm" => Ok(Self::Aes256Gcm),
            other => Err(CryptoError::new(format!(
                "Unsupported encryption algorithm: {other}"
            ))),
        }
    }
}

#[derive(Debug, Clone)]
pub struct LocalEncryptionKey {
    algorithm: EncryptionAlgorithm,
    key: [u8; KEY_LEN],
    key_id: String,
}

impl LocalEncryptionKey {
    pub fn new(algorithm: EncryptionAlgorithm, key: [u8; KEY_LEN]) -> Self {
        Self {
            algorithm,
            key,
            key_id: "local".to_string(),
        }
    }

    pub fn parse_key_file(value: &str) -> Result<Self, CryptoError> {
        let value = value.trim();
        let parts = value.split(':').collect::<Vec<_>>();
        if parts.len() != 3 || parts[0] != KEY_PREFIX {
            return Err(CryptoError::new(format!(
                "Invalid RustDB encryption key file. Expected {KEY_PREFIX}:<algorithm>:<base64-32-byte-key>"
            )));
        }

        let algorithm = EncryptionAlgorithm::parse(parts[1])?;
        let decoded = BASE64
            .decode(parts[2])
            .map_err(|error| CryptoError::new(format!("Invalid base64 encryption key: {error}")))?;
        let key = decoded.try_into().map_err(|_| {
            CryptoError::new(format!("RustDB encryption keys must be {KEY_LEN} bytes"))
        })?;

        Ok(Self::new(algorithm, key))
    }

    pub fn to_key_file(&self) -> String {
        format!(
            "{KEY_PREFIX}:{}:{}",
            self.algorithm.key_file_name(),
            BASE64.encode(self.key)
        )
    }

    pub fn algorithm(&self) -> EncryptionAlgorithm {
        self.algorithm
    }
}

#[derive(Debug, Clone)]
pub enum PayloadCrypto {
    Plain,
    Local(LocalEncryptionKey),
}

impl PayloadCrypto {
    pub fn plain() -> Self {
        Self::Plain
    }

    pub fn local(key: LocalEncryptionKey) -> Self {
        Self::Local(key)
    }

    pub fn is_encrypted(&self) -> bool {
        matches!(self, Self::Local(_))
    }

    pub fn algorithm_name(&self) -> Option<&'static str> {
        match self {
            Self::Plain => None,
            Self::Local(key) => Some(key.algorithm.name()),
        }
    }
}

pub trait EncryptionProvider {
    fn encrypt(&self, aad: &[u8], plaintext: &[u8]) -> Result<Vec<u8>, CryptoError>;
    fn decrypt(&self, aad: &[u8], ciphertext: &[u8]) -> Result<Vec<u8>, CryptoError>;
}

impl EncryptionProvider for PayloadCrypto {
    fn encrypt(&self, aad: &[u8], plaintext: &[u8]) -> Result<Vec<u8>, CryptoError> {
        match self {
            Self::Plain => Ok(plaintext.to_vec()),
            Self::Local(key) => Ok(key.encrypt_to_envelope(aad, plaintext)?.into_bytes()),
        }
    }

    fn decrypt(&self, aad: &[u8], ciphertext: &[u8]) -> Result<Vec<u8>, CryptoError> {
        match self {
            Self::Plain => {
                let value = std::str::from_utf8(ciphertext).map_err(|error| {
                    CryptoError::new(format!("Invalid plaintext payload encoding: {error}"))
                })?;
                if is_encrypted_payload(value) {
                    return Err(CryptoError::new(
                        "Encrypted payload requires a RustDB encryption key",
                    ));
                }
                Ok(ciphertext.to_vec())
            }
            Self::Local(key) => {
                let value = std::str::from_utf8(ciphertext).map_err(|error| {
                    CryptoError::new(format!("Invalid encrypted payload encoding: {error}"))
                })?;
                key.decrypt_from_envelope(aad, value)
            }
        }
    }
}

impl LocalEncryptionKey {
    fn encrypt_to_envelope(&self, aad: &[u8], plaintext: &[u8]) -> Result<String, CryptoError> {
        let mut nonce = vec![0u8; self.algorithm.nonce_len()];
        OsRng.fill_bytes(&mut nonce);
        let ciphertext = match self.algorithm {
            EncryptionAlgorithm::XChaCha20Poly1305 => {
                let cipher = XChaCha20Poly1305::new_from_slice(&self.key)
                    .map_err(|_| CryptoError::new("Invalid XChaCha20Poly1305 key"))?;
                cipher.encrypt(
                    XNonce::from_slice(&nonce),
                    Payload {
                        msg: plaintext,
                        aad,
                    },
                )
            }
            EncryptionAlgorithm::Aes256Gcm => {
                let cipher = Aes256Gcm::new_from_slice(&self.key)
                    .map_err(|_| CryptoError::new("Invalid AES-256-GCM key"))?;
                cipher.encrypt(
                    AesNonce::from_slice(&nonce),
                    Payload {
                        msg: plaintext,
                        aad,
                    },
                )
            }
        }
        .map_err(|_| CryptoError::new("RustDB payload encryption failed"))?;

        serde_json::to_string(&EncryptedEnvelope {
            rustdb_encryption: ENVELOPE_VERSION,
            alg: self.algorithm.name(),
            key_id: self.key_id.as_str(),
            nonce: BASE64.encode(nonce),
            ciphertext: BASE64.encode(ciphertext),
        })
        .map_err(|error| CryptoError::new(format!("Could not encode encryption envelope: {error}")))
    }

    fn decrypt_from_envelope(&self, aad: &[u8], value: &str) -> Result<Vec<u8>, CryptoError> {
        let envelope = serde_json::from_str::<EncryptedEnvelope<'_>>(value).map_err(|error| {
            CryptoError::new(format!("Invalid RustDB encryption envelope: {error}"))
        })?;
        if envelope.rustdb_encryption != ENVELOPE_VERSION {
            return Err(CryptoError::new(format!(
                "Unsupported RustDB encryption envelope version: {}",
                envelope.rustdb_encryption
            )));
        }
        let envelope_algorithm = EncryptionAlgorithm::parse(envelope.alg)?;
        if envelope_algorithm != self.algorithm {
            return Err(CryptoError::new(format!(
                "Payload uses {}, but configured key uses {}",
                envelope_algorithm.name(),
                self.algorithm.name()
            )));
        }
        let nonce = BASE64
            .decode(envelope.nonce)
            .map_err(|error| CryptoError::new(format!("Invalid encrypted nonce: {error}")))?;
        if nonce.len() != self.algorithm.nonce_len() {
            return Err(CryptoError::new("Invalid encrypted nonce length"));
        }
        let ciphertext = BASE64
            .decode(envelope.ciphertext)
            .map_err(|error| CryptoError::new(format!("Invalid encrypted ciphertext: {error}")))?;

        match self.algorithm {
            EncryptionAlgorithm::XChaCha20Poly1305 => {
                let cipher = XChaCha20Poly1305::new_from_slice(&self.key)
                    .map_err(|_| CryptoError::new("Invalid XChaCha20Poly1305 key"))?;
                cipher.decrypt(
                    XNonce::from_slice(&nonce),
                    Payload {
                        msg: &ciphertext,
                        aad,
                    },
                )
            }
            EncryptionAlgorithm::Aes256Gcm => {
                let cipher = Aes256Gcm::new_from_slice(&self.key)
                    .map_err(|_| CryptoError::new("Invalid AES-256-GCM key"))?;
                cipher.decrypt(
                    AesNonce::from_slice(&nonce),
                    Payload {
                        msg: &ciphertext,
                        aad,
                    },
                )
            }
        }
        .map_err(|_| CryptoError::new("RustDB payload decryption failed"))
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct EncryptedEnvelope<'a> {
    rustdb_encryption: u8,
    alg: &'a str,
    key_id: &'a str,
    nonce: String,
    ciphertext: String,
}

pub fn is_encrypted_payload(value: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(value)
        .ok()
        .and_then(|value| {
            value
                .get(ENVELOPE_MARKER)
                .and_then(serde_json::Value::as_u64)
        })
        .is_some_and(|version| version == ENVELOPE_VERSION as u64)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CryptoError {
    message: String,
}

impl CryptoError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for CryptoError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl Error for CryptoError {}

#[cfg(test)]
mod tests {
    use super::*;

    const KEY: [u8; KEY_LEN] = [7; KEY_LEN];

    #[test]
    fn key_file_round_trips_xchacha20poly1305() {
        let key = LocalEncryptionKey::new(EncryptionAlgorithm::XChaCha20Poly1305, KEY);
        let parsed = LocalEncryptionKey::parse_key_file(&key.to_key_file()).unwrap();
        assert_eq!(parsed.algorithm(), EncryptionAlgorithm::XChaCha20Poly1305);
        assert_eq!(parsed.to_key_file(), key.to_key_file());
    }

    #[test]
    fn key_file_round_trips_aes_256_gcm() {
        let key = LocalEncryptionKey::new(EncryptionAlgorithm::Aes256Gcm, KEY);
        let parsed = LocalEncryptionKey::parse_key_file(&key.to_key_file()).unwrap();
        assert_eq!(parsed.algorithm(), EncryptionAlgorithm::Aes256Gcm);
        assert_eq!(parsed.to_key_file(), key.to_key_file());
    }

    #[test]
    fn local_payload_encryption_round_trips_for_supported_algorithms() {
        for algorithm in [
            EncryptionAlgorithm::XChaCha20Poly1305,
            EncryptionAlgorithm::Aes256Gcm,
        ] {
            let crypto = PayloadCrypto::local(LocalEncryptionKey::new(algorithm, KEY));
            let aad = b"rustdb:test:aad";
            let plaintext = br#"{"pk":{"S":"user#1"},"name":{"S":"Ada"}}"#;
            let ciphertext = crypto.encrypt(aad, plaintext).unwrap();
            assert_ne!(ciphertext, plaintext);
            assert!(is_encrypted_payload(
                std::str::from_utf8(&ciphertext).unwrap()
            ));
            assert_eq!(crypto.decrypt(aad, &ciphertext).unwrap(), plaintext);
        }
    }

    #[test]
    fn aad_mismatch_rejects_decryption() {
        let crypto = PayloadCrypto::local(LocalEncryptionKey::new(
            EncryptionAlgorithm::XChaCha20Poly1305,
            KEY,
        ));
        let ciphertext = crypto.encrypt(b"right", b"payload").unwrap();
        assert!(crypto.decrypt(b"wrong", &ciphertext).is_err());
    }

    #[test]
    fn plaintext_provider_rejects_encrypted_payloads() {
        let encrypted =
            PayloadCrypto::local(LocalEncryptionKey::new(EncryptionAlgorithm::Aes256Gcm, KEY))
                .encrypt(b"aad", b"payload")
                .unwrap();
        assert!(PayloadCrypto::plain().decrypt(b"aad", &encrypted).is_err());
    }
}
