use std::env;

fn main() {
    println!("cargo:rerun-if-changed=c/rustdb_crc32c.h");
    println!("cargo:rerun-if-changed=c/crc32c_scalar.c");
    println!("cargo:rerun-if-changed=c/crc32c_aarch64.c");
    println!("cargo:rustc-check-cfg=cfg(rustdb_checksum_aarch64_crc_c)");

    cc::Build::new()
        .file("c/crc32c_scalar.c")
        .include("c")
        .warnings(false)
        .compile("rustdb_crc32c_scalar");

    let target_arch = env::var("CARGO_CFG_TARGET_ARCH").unwrap_or_default();
    let target_os = env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();
    if target_arch == "aarch64" && target_os == "linux" {
        cc::Build::new()
            .file("c/crc32c_aarch64.c")
            .include("c")
            .flag_if_supported("-march=armv8-a+crc")
            .warnings(false)
            .compile("rustdb_crc32c_aarch64");
        println!("cargo:rustc-cfg=rustdb_checksum_aarch64_crc_c");
    }
}
