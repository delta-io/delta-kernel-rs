//! Criterion measurements of peak additional requested Rust heap allocation bytes.

use criterion::measurement::{Measurement, ValueFormatter};
use delta_kernel_ffi::{get_heap_memory_stats, reset_heap_memory_stats};

/// Measures process-wide allocation peaks relative to live bytes at the start of each iteration.
///
/// Runner setup is excluded. Allocations on worker threads are included, as are unrelated
/// concurrent allocations. Callers must serialize measurements and wait for workload tasks to
/// finish before returning. The counters measure requested Rust heap bytes. Stack memory, RSS,
/// and allocator overhead are excluded.
pub struct HeapMemory;

impl HeapMemory {
    /// Sums separate measurement windows so Criterion can compute bytes per workload iteration.
    ///
    /// Use this with [`criterion::Bencher::iter_custom`]. A single window around a batch would
    /// measure its maximum rather than the sum of its iterations, making Criterion's
    /// normalization incorrect. The routine must finish and release its temporary results
    /// within each call.
    pub fn measure_iterations(&self, iterations: u64, routine: impl FnMut()) -> f64 {
        measure_iterations(self, iterations, routine)
    }
}

impl Measurement for HeapMemory {
    type Intermediate = u64;
    type Value = f64;

    fn start(&self) -> Self::Intermediate {
        reset_heap_memory_stats().current_bytes
    }

    fn end(&self, baseline: Self::Intermediate) -> Self::Value {
        get_heap_memory_stats().max_bytes.saturating_sub(baseline) as f64
    }

    fn add(&self, first: &Self::Value, second: &Self::Value) -> Self::Value {
        first + second
    }

    fn zero(&self) -> Self::Value {
        0.0
    }

    fn to_f64(&self, value: &Self::Value) -> f64 {
        *value
    }

    fn formatter(&self) -> &dyn ValueFormatter {
        &BytesFormatter
    }
}

struct BytesFormatter;

impl ValueFormatter for BytesFormatter {
    fn scale_values(&self, typical: f64, values: &mut [f64]) -> &'static str {
        let (scale, unit) = if typical >= 1_073_741_824.0 {
            (1_073_741_824.0, "GiB")
        } else if typical >= 1_048_576.0 {
            (1_048_576.0, "MiB")
        } else if typical >= 1024.0 {
            (1024.0, "KiB")
        } else {
            (1.0, "B")
        };
        for value in values {
            *value /= scale;
        }
        unit
    }

    fn scale_throughputs(
        &self,
        typical: f64,
        _throughput: &criterion::Throughput,
        values: &mut [f64],
    ) -> &'static str {
        self.scale_values(typical, values)
    }

    fn scale_for_machines(&self, _values: &mut [f64]) -> &'static str {
        "B"
    }
}

fn measure_iterations<M: Measurement>(
    measurement: &M,
    iterations: u64,
    mut routine: impl FnMut(),
) -> M::Value {
    let mut total = measurement.zero();
    for _ in 0..iterations {
        let baseline = measurement.start();
        routine();
        total = measurement.add(&total, &measurement.end(baseline));
    }
    total
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use criterion::Throughput;
    use rstest::rstest;

    use super::{BytesFormatter, HeapMemory, Measurement, ValueFormatter, measure_iterations};

    struct ScriptedMeasurement {
        samples: [f64; 3],
        next: Cell<usize>,
    }

    impl Measurement for ScriptedMeasurement {
        type Intermediate = usize;
        type Value = f64;

        fn start(&self) -> usize {
            let next = self.next.get();
            self.next.set(next + 1);
            next
        }

        fn end(&self, sample: usize) -> f64 {
            self.samples[sample]
        }

        fn add(&self, first: &f64, second: &f64) -> f64 {
            first + second
        }

        fn zero(&self) -> f64 {
            0.0
        }

        fn to_f64(&self, value: &f64) -> f64 {
            *value
        }

        fn formatter(&self) -> &dyn ValueFormatter {
            &BytesFormatter
        }
    }

    #[test]
    fn sums_independent_windows_for_criterion_iteration_normalization() {
        // GIVEN: workload iterations have different allocation peaks.
        let measurement = ScriptedMeasurement {
            samples: [3072.0, 1024.0, 2048.0],
            next: Cell::new(0),
        };
        let mut executions = 0;

        // WHEN: Criterion requests a batch of three iterations.
        let total = measure_iterations(&measurement, 3, || executions += 1);

        // THEN: normalization yields the mean peak, with one window per execution.
        assert_eq!(total / 3.0, 2048.0);
        assert_eq!(measurement.next.get(), 3);
        assert_eq!(executions, 3);
        let mut normalized = [measurement.to_f64(&total) / 3.0];
        assert_eq!(
            measurement
                .formatter()
                .scale_values(normalized[0], &mut normalized),
            "KiB"
        );
        assert_eq!(normalized, [2.0]);
    }

    #[rstest]
    #[case::bytes(1.0, "B")]
    #[case::kibibytes(1024.0, "KiB")]
    #[case::mebibytes(1_048_576.0, "MiB")]
    #[case::gibibytes(1_073_741_824.0, "GiB")]
    fn formats_bytes_using_each_binary_unit(#[case] typical: f64, #[case] unit: &str) {
        let formatter = BytesFormatter;
        let mut values = [typical, typical * 2.0, 0.0];
        assert_eq!(formatter.scale_values(typical, &mut values), unit);
        assert_eq!(values, [1.0, 2.0, 0.0]);
    }

    #[test]
    fn formats_throughput_and_machine_values_in_bytes() {
        let formatter = BytesFormatter;
        let mut values = [2048.0];
        assert_eq!(
            formatter.scale_throughputs(2048.0, &Throughput::Elements(1), &mut values),
            "KiB"
        );
        assert_eq!(values, [2.0]);
        let mut raw_values = [2048.0, 4096.0];
        assert_eq!(formatter.scale_for_machines(&mut raw_values), "B");
        assert_eq!(raw_values, [2048.0, 4096.0]);
    }

    #[test]
    fn heap_measurement_combines_values_and_normalizes() {
        // GIVEN: three workload iterations have different heap peaks in raw bytes.
        let measurement = HeapMemory;
        let total = [3072.0, 1024.0, 2048.0]
            .into_iter()
            .fold(measurement.zero(), |total, peak| {
                measurement.add(&total, &peak)
            });
        // WHEN: Criterion normalizes the accumulated value and formats it for display.
        let mut per_iteration = [measurement.to_f64(&total) / 3.0];
        let unit = measurement
            .formatter()
            .scale_values(per_iteration[0], &mut per_iteration);
        // THEN: the mean is displayed in KiB, and out-of-window baselines cannot underflow.
        assert_eq!(per_iteration, [2.0]);
        assert_eq!(unit, "KiB");
        assert_eq!(measurement.end(u64::MAX), 0.0);
    }
}
