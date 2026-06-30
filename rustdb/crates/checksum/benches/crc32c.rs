use criterion::{BenchmarkId, Criterion, Throughput, black_box, criterion_group, criterion_main};

const SIZES: &[usize] = &[64, 256, 1024, 4096, 64 * 1024, 1024 * 1024];

fn bench_crc32c(c: &mut Criterion) {
    let mut group = c.benchmark_group("crc32c");
    for &size in SIZES {
        let data = test_data(size);
        group.throughput(Throughput::Bytes(size as u64));
        group.bench_with_input(BenchmarkId::new("auto", size), &data, |bench, data| {
            bench.iter(|| rustdb_checksum::crc32c(black_box(data)));
        });
        group.bench_with_input(BenchmarkId::new("scalar", size), &data, |bench, data| {
            bench.iter(|| rustdb_checksum::crc32c_scalar_reference(black_box(data)));
        });
    }
    group.finish();
}

fn test_data(size: usize) -> Vec<u8> {
    let mut data = vec![0u8; size];
    for (index, byte) in data.iter_mut().enumerate() {
        *byte = (index as u8).wrapping_mul(31).wrapping_add(17);
    }
    data
}

criterion_group!(benches, bench_crc32c);
criterion_main!(benches);
