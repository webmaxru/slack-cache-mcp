//! anchor-interval-v1 from issue #32 §4.4.
//!
//! Times are Slack epoch seconds compared as f64, with a 1e-6 tolerance so a
//! captured reply timestamp matches its anchor.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Interval {
    pub missing: i64,
    pub fixed: i64,
}

#[derive(Debug, Clone)]
pub struct ThreadBounds {
    pub intervals: Vec<(f64, f64, i64, i64)>,
    pub inconsistent: u64,
    pub last_repaired: i64,
    pub captured: i64,
}

pub fn thread_bounds(root: f64, captured: &[f64], anchors: &[(f64, i64)]) -> ThreadBounds {
    let mut prev_l = root;
    let mut prev = 0i64;
    let mut intervals = Vec::new();
    let mut inconsistent = 0u64;
    for &(l, rc) in anchors {
        let captured_le = captured.iter().filter(|c| **c <= l + 1e-6).count() as i64;
        let repaired = rc.max(captured_le).max(prev);
        let in_gap = captured
            .iter()
            .filter(|c| **c > prev_l + 1e-9 && **c <= l + 1e-6)
            .count() as i64;
        let mut missing = (repaired - prev) - in_gap;
        if missing < 0 {
            missing = 0;
            inconsistent += 1;
        }
        let tip_captured = captured.iter().any(|c| (*c - l).abs() < 1e-4);
        let fixed = if missing > 0 && !tip_captured { 1 } else { 0 };
        intervals.push((prev_l, l, missing, fixed));
        prev_l = l;
        prev = repaired;
    }
    ThreadBounds {
        intervals,
        inconsistent,
        last_repaired: prev,
        captured: captured.len() as i64,
    }
}

pub fn window_bounds(bounds: &ThreadBounds, start: f64, until: f64) -> (i64, i64) {
    let mut min_v = 0i64;
    let mut max_v = 0i64;
    for &(a, l, missing, fixed) in &bounds.intervals {
        if a >= start && l < until {
            min_v += missing;
            max_v += missing;
        } else if a < until && l >= start {
            let in_l = if start <= l && l < until { 1 } else { 0 };
            min_v += fixed * in_l;
            max_v += fixed * in_l + (missing - fixed);
        }
    }
    (min_v, max_v)
}

pub fn all_time_gap(bounds: &ThreadBounds) -> i64 {
    bounds.last_repaired - bounds.captured
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn properties_hold_for_a_small_thread() {
        let root = 100.0;
        let captured = vec![110.0, 120.0, 150.0];
        let anchors = vec![(120.0, 2), (140.0, 5), (180.0, 6)];
        let bounds = thread_bounds(root, &captured, &anchors);
        assert_eq!(all_time_gap(&bounds), window_bounds(&bounds, 0.0, 1000.0).0);
        assert_eq!(all_time_gap(&bounds), window_bounds(&bounds, 0.0, 1000.0).1);
        let (min_all, max_all) = window_bounds(&bounds, 0.0, 1000.0);
        let (a_min, a_max) = window_bounds(&bounds, 0.0, 130.0);
        let (b_min, b_max) = window_bounds(&bounds, 130.0, 1000.0);
        assert!(min_all >= a_min + b_min);
        assert!(max_all <= a_max + b_max);
        assert!(a_min >= 0 && a_min <= a_max);
    }
}
