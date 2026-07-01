use std::sync::OnceLock;

pub const CHECKSUM_BACKEND_ENV: &str = "RUSTDB_CHECKSUM_BACKEND";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChecksumBackend {
    Scalar,
    Aarch64Crc,
}

impl ChecksumBackend {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Scalar => "scalar",
            Self::Aarch64Crc => "aarch64-crc",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BackendOverride {
    Auto,
    Scalar,
}

impl BackendOverride {
    fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Scalar => "scalar",
        }
    }
}

static BACKEND: OnceLock<ChecksumBackend> = OnceLock::new();

unsafe extern "C" {
    fn rustdb_crc32c_scalar(seed: u32, data: *const u8, len: usize) -> u32;

    #[cfg(rustdb_checksum_aarch64_crc_c)]
    fn rustdb_crc32c_aarch64(seed: u32, data: *const u8, len: usize) -> u32;
}

pub fn crc32c(bytes: &[u8]) -> u32 {
    crc32c_with_seed(0, bytes)
}

pub fn crc32c_with_seed(seed: u32, bytes: &[u8]) -> u32 {
    match backend() {
        ChecksumBackend::Scalar => crc32c_scalar_reference_with_seed(seed, bytes),
        ChecksumBackend::Aarch64Crc => {
            #[cfg(rustdb_checksum_aarch64_crc_c)]
            {
                return unsafe { rustdb_crc32c_aarch64(seed, bytes.as_ptr(), bytes.len()) };
            }

            #[allow(unreachable_code)]
            crc32c_scalar_reference_with_seed(seed, bytes)
        }
    }
}

pub fn backend() -> ChecksumBackend {
    *BACKEND.get_or_init(resolve_backend)
}

pub fn backend_name() -> &'static str {
    backend().as_str()
}

pub fn environment_override() -> &'static str {
    backend_override().as_str()
}

pub fn target_arch() -> &'static str {
    std::env::consts::ARCH
}

pub fn hardware_crc_detected() -> bool {
    hardware_crc_available()
}

fn resolve_backend() -> ChecksumBackend {
    if backend_override() == BackendOverride::Scalar {
        return ChecksumBackend::Scalar;
    }
    detected_backend()
}

fn detected_backend() -> ChecksumBackend {
    #[cfg(rustdb_checksum_aarch64_crc_c)]
    {
        if hardware_crc_available() {
            return ChecksumBackend::Aarch64Crc;
        }
    }
    ChecksumBackend::Scalar
}

fn hardware_crc_available() -> bool {
    #[cfg(rustdb_checksum_aarch64_crc_c)]
    {
        return std::arch::is_aarch64_feature_detected!("crc");
    }

    #[allow(unreachable_code)]
    false
}

fn backend_override() -> BackendOverride {
    std::env::var(CHECKSUM_BACKEND_ENV)
        .ok()
        .and_then(|value| parse_backend_override(&value))
        .unwrap_or(BackendOverride::Auto)
}

fn parse_backend_override(value: &str) -> Option<BackendOverride> {
    match value.trim().to_ascii_lowercase().as_str() {
        "" | "auto" => Some(BackendOverride::Auto),
        "scalar" => Some(BackendOverride::Scalar),
        _ => None,
    }
}

pub fn crc32c_scalar_reference(bytes: &[u8]) -> u32 {
    crc32c_scalar_reference_with_seed(0, bytes)
}

pub fn crc32c_scalar_reference_with_seed(seed: u32, bytes: &[u8]) -> u32 {
    unsafe { rustdb_crc32c_scalar(seed, bytes.as_ptr(), bytes.len()) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc32c_matches_known_vector() {
        assert_eq!(crc32c(b"123456789"), 0xe306_9283);
        assert_eq!(crc32c_scalar_reference(b"123456789"), 0xe306_9283);
    }

    #[test]
    fn crc32c_supports_incremental_seed() {
        let whole = crc32c(b"hello rustdb checksum");
        let seed = crc32c(b"hello ");
        assert_eq!(crc32c_with_seed(seed, b"rustdb checksum"), whole);
    }

    #[test]
    fn selected_inputs_match_scalar_reference() {
        for input in [
            b"".as_slice(),
            b"a",
            b"item_json",
            b"{\"pk\":{\"S\":\"user#1\"},\"name\":{\"S\":\"Ada\"}}",
            &[0, 1, 2, 3, 4, 5, 250, 251, 252, 253, 254, 255],
        ] {
            assert_eq!(crc32c(input), crc32c_scalar_reference(input));
        }
    }

    #[test]
    fn backend_override_parser_accepts_supported_values() {
        assert_eq!(parse_backend_override("auto"), Some(BackendOverride::Auto));
        assert_eq!(parse_backend_override("AUTO"), Some(BackendOverride::Auto));
        assert_eq!(
            parse_backend_override(" scalar "),
            Some(BackendOverride::Scalar)
        );
        assert_eq!(parse_backend_override("hardware"), None);
    }
}
