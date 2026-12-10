#![cfg(feature = "native-memory")]

use std::hint::black_box;

use delta_kernel_benchmarks::native_memory::NativeMemory;

#[test]
fn excludes_live_fixtures_and_rebases_each_iteration_after_a_larger_peak() {
    // GIVEN: a live fixture and an earlier peak exceed the workload's allocation.
    const WORKLOAD_BYTES: usize = 1024 * 1024;
    let fixture = black_box(vec![0_u8; 8 * WORKLOAD_BYTES]);
    drop(black_box(vec![0_u8; 4 * WORKLOAD_BYTES]));

    // WHEN: measuring repeated temporary allocations, followed by a smaller workload.
    let peak = NativeMemory.measure_iterations(3, || {
        drop(black_box(vec![0_u8; WORKLOAD_BYTES]));
    });
    let smaller_peak = NativeMemory.measure_iterations(2, || {
        drop(black_box(vec![0_u8; WORKLOAD_BYTES / 2]));
    });

    // THEN: fixtures and prior peaks are excluded, allowing small harness allocations as noise.
    let expected = WORKLOAD_BYTES as f64;
    assert!((expected..expected + 4096.0).contains(&(peak / 3.0)));
    assert!((expected / 2.0..expected / 2.0 + 4096.0).contains(&(smaller_peak / 2.0)));
    black_box(fixture);
}
