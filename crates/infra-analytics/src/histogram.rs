/// Upper bounds in milliseconds. The last stored count is everything above 10 seconds.
pub const LATENCY_UPPER_MS: [u64; 13] = [
    1, 2, 5, 10, 20, 50, 100, 200, 500, 1_000, 2_000, 5_000, 10_000,
];
pub const HISTOGRAM_BUCKETS: usize = LATENCY_UPPER_MS.len() + 1;

pub fn empty_buckets() -> Vec<u64> {
    vec![0; HISTOGRAM_BUCKETS]
}

pub fn observe_ms(buckets: &mut [u64], ms: f64) {
    if !ms.is_finite() || ms < 0.0 || buckets.len() != HISTOGRAM_BUCKETS {
        return;
    }
    let index = LATENCY_UPPER_MS
        .iter()
        .position(|bound| ms <= *bound as f64)
        .unwrap_or(LATENCY_UPPER_MS.len());
    buckets[index] += 1;
}

pub fn merge_buckets(into: &mut [u64], from: &[u64]) {
    for (slot, count) in into.iter_mut().zip(from) {
        *slot += *count;
    }
}

/// Smallest bucket upper bound whose cumulative count reaches `quantile`.
/// A result in the overflow bucket is `None` because that bound is not finite.
pub fn histogram_upper_ms(buckets: &[u64], quantile: f64) -> Option<u64> {
    if !(0.0..=1.0).contains(&quantile) {
        return None;
    }
    let total: u64 = buckets.iter().sum();
    if total == 0 {
        return None;
    }
    let need = ((quantile * total as f64).ceil() as u64).max(1);
    let mut seen = 0u64;
    for (index, count) in buckets.iter().enumerate() {
        seen += *count;
        if seen >= need {
            return LATENCY_UPPER_MS.get(index).copied();
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merged_buckets_keep_one_upper_bound() {
        let mut left = empty_buckets();
        let mut right = empty_buckets();
        for _ in 0..10 {
            observe_ms(&mut left, 3.0);
            observe_ms(&mut right, 3.0);
        }
        merge_buckets(&mut left, &right);
        assert_eq!(left.iter().sum::<u64>(), 20);
        assert_eq!(histogram_upper_ms(&left, 0.95), Some(5));
        let mut overflow = empty_buckets();
        observe_ms(&mut overflow, 20_000.0);
        assert_eq!(histogram_upper_ms(&overflow, 0.95), None);
    }
}
