use std::hint::black_box;
use std::time::Instant;

fn main() {
    let size = parse_arg(1).unwrap_or(1024 * 1024);
    let iterations = parse_arg(2).unwrap_or(1024);
    let mut data = vec![0u8; size];
    for (index, byte) in data.iter_mut().enumerate() {
        *byte = (index as u8).wrapping_mul(31).wrapping_add(17);
    }

    let started = Instant::now();
    let mut checksum = 0u32;
    for _ in 0..iterations {
        checksum = checksum.wrapping_add(rustdb_checksum::crc32c(black_box(&data)));
    }
    let elapsed = started.elapsed();
    let bytes = size as f64 * iterations as f64;
    let mib_per_second = bytes / elapsed.as_secs_f64() / 1024.0 / 1024.0;

    println!("backend: {:?}", rustdb_checksum::backend());
    println!("size: {size}");
    println!("iterations: {iterations}");
    println!("checksum: {checksum:08x}");
    println!("elapsed_ms: {:.3}", elapsed.as_secs_f64() * 1000.0);
    println!("throughput_mib_s: {mib_per_second:.2}");
}

fn parse_arg(index: usize) -> Option<usize> {
    std::env::args().nth(index)?.parse().ok()
}
