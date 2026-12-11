//! Exact latency percentiles over sorted samples.

use serde::Serialize;

/// Latency summary in milliseconds, computed from microsecond samples.
#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
pub struct Summary {
    pub samples: u64,
    pub mean: f64,
    pub p50: f64,
    pub p90: f64,
    pub p99: f64,
    pub max: f64,
}

/// Returns the nearest-rank percentile of ascending `sorted` samples.
///
/// The nearest-rank percentile `p` is the smallest sample such that at least
/// `p` percent of samples are less than or equal to it. Returns `None` when
/// there are no samples. `p` is clamped to `0..=100`.
pub fn percentile(sorted: &[u64], p: f64) -> Option<u64> {
    if sorted.is_empty() {
        return None;
    }
    let p = p.clamp(0.0, 100.0);
    let n = sorted.len();
    // Ranks are 1-based; rank 0 for p = 0 maps to the minimum.
    let rank = ((p / 100.0) * n as f64).ceil() as usize;
    sorted.get(rank.clamp(1, n) - 1).copied()
}

/// Sorts microsecond samples and summarizes them in milliseconds.
pub fn summarize(samples: &mut [u64]) -> Option<Summary> {
    if samples.is_empty() {
        return None;
    }
    samples.sort_unstable();
    let total: u128 = samples.iter().map(|&s| u128::from(s)).sum();
    let mean = total as f64 / samples.len() as f64 / 1000.0;
    let ms = |p: f64| percentile(samples, p).map_or(0.0, micros_to_ms);
    Some(Summary {
        samples: samples.len() as u64,
        mean: round3(mean),
        p50: ms(50.0),
        p90: ms(90.0),
        p99: ms(99.0),
        max: ms(100.0),
    })
}

/// Converts microseconds to milliseconds.
pub fn micros_to_ms(micros: u64) -> f64 {
    micros as f64 / 1000.0
}

/// Rounds to three decimal places (microsecond resolution in milliseconds).
pub fn round3(value: f64) -> f64 {
    (value * 1000.0).round() / 1000.0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nearest_rank_percentiles() {
        let sorted: Vec<u64> = (1..=100).collect();
        assert_eq!(percentile(&sorted, 50.0), Some(50));
        assert_eq!(percentile(&sorted, 90.0), Some(90));
        assert_eq!(percentile(&sorted, 99.0), Some(99));
        assert_eq!(percentile(&sorted, 100.0), Some(100));
        assert_eq!(percentile(&sorted, 0.0), Some(1));
        assert_eq!(percentile(&sorted, 99.5), Some(100));
    }

    #[test]
    fn percentiles_of_small_samples() {
        assert_eq!(percentile(&[], 50.0), None);
        assert_eq!(percentile(&[7], 0.0), Some(7));
        assert_eq!(percentile(&[7], 99.0), Some(7));
        // Ten samples: p50 is the 5th, p90 the 9th, p99 the 10th.
        let sorted = [10, 20, 30, 40, 50, 60, 70, 80, 90, 100];
        assert_eq!(percentile(&sorted, 50.0), Some(50));
        assert_eq!(percentile(&sorted, 90.0), Some(90));
        assert_eq!(percentile(&sorted, 99.0), Some(100));
        assert_eq!(percentile(&sorted, 150.0), Some(100));
        assert_eq!(percentile(&sorted, -1.0), Some(10));
    }

    #[test]
    fn summarize_sorts_and_converts_to_milliseconds() {
        let mut samples = vec![3000, 1000, 2000, 4000];
        let summary = summarize(&mut samples).expect("non-empty");
        assert_eq!(samples, vec![1000, 2000, 3000, 4000]);
        assert_eq!(summary.samples, 4);
        assert!((summary.mean - 2.5).abs() < f64::EPSILON);
        assert!((summary.p50 - 2.0).abs() < f64::EPSILON);
        assert!((summary.p90 - 4.0).abs() < f64::EPSILON);
        assert!((summary.max - 4.0).abs() < f64::EPSILON);
        assert_eq!(summarize(&mut []), None);
    }
}
