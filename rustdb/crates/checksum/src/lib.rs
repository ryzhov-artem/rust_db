#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChecksumBackend {
    Scalar,
    Aarch64Crc,
}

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
    #[cfg(rustdb_checksum_aarch64_crc_c)]
    {
        if std::arch::is_aarch64_feature_detected!("crc") {
            return ChecksumBackend::Aarch64Crc;
        }
    }
    ChecksumBackend::Scalar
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
}
