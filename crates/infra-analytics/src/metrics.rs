use serde::Serialize;

#[derive(Clone, Debug, Serialize)]
pub struct Metric {
    pub value: Option<f64>,
    pub unit: &'static str,
    pub status: &'static str,
    pub reason: Option<String>,
    pub numerator: String,
    pub measured_n: String,
    pub eligible_n: String,
    pub method: &'static str,
}

pub fn llm_calls(n: u64) -> Metric {
    Metric {
        value: Some(n as f64),
        unit: "count",
        status: "known",
        reason: None,
        numerator: n.to_string(),
        measured_n: n.to_string(),
        eligible_n: n.to_string(),
        method: "llm_calls/v1",
    }
}

pub fn tool_observations(n: u64) -> Metric {
    Metric {
        value: Some(n as f64),
        unit: "count",
        status: "known",
        reason: None,
        numerator: n.to_string(),
        measured_n: n.to_string(),
        eligible_n: n.to_string(),
        method: "tool_observations/v1",
    }
}

pub fn error_rate(errors: u64, eligible: u64) -> Metric {
    let value = if eligible >= 30 {
        Some(errors as f64 / eligible as f64)
    } else {
        None
    };
    Metric {
        value,
        unit: "ratio",
        status: if eligible == 0 {
            "unknown"
        } else if eligible < 30 {
            "limited"
        } else {
            "known"
        },
        reason: if eligible < 30 {
            Some("limited evidence".into())
        } else {
            None
        },
        numerator: errors.to_string(),
        measured_n: eligible.to_string(),
        eligible_n: eligible.to_string(),
        method: "llm_error_rate/v1",
    }
}

pub fn token_sum(sum: u64, known: u64, eligible: u64) -> Metric {
    Metric {
        value: if known == 0 { None } else { Some(sum as f64) },
        unit: "tokens",
        status: if known == 0 {
            "unknown"
        } else if known < eligible {
            "partial"
        } else {
            "known"
        },
        reason: if known == 0 {
            Some("usage absent".into())
        } else {
            None
        },
        numerator: sum.to_string(),
        measured_n: known.to_string(),
        eligible_n: eligible.to_string(),
        method: "token_sum/v1",
    }
}

pub fn latency_summary(samples_ms: &[f64]) -> Metric {
    latency_quantile(samples_ms, 0.95, "latency_p95/v1")
}

pub fn latency_p50(samples_ms: &[f64]) -> Metric {
    latency_quantile(samples_ms, 0.50, "latency_p50/v1")
}

fn latency_quantile(samples_ms: &[f64], quantile: f64, method: &'static str) -> Metric {
    let label = if method.contains("p50") { "p50" } else { "p95" };
    if samples_ms.len() < 20 {
        let max = samples_ms.iter().copied().fold(0.0_f64, f64::max);
        return Metric {
            value: None,
            unit: "ms",
            status: "limited",
            reason: Some(format!("{label} withheld; max={max}")),
            numerator: "0".into(),
            measured_n: samples_ms.len().to_string(),
            eligible_n: samples_ms.len().to_string(),
            method,
        };
    }
    let mut sorted = samples_ms.to_vec();
    sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let idx = ((sorted.len() as f64) * quantile).ceil() as usize - 1;
    let value = sorted[idx.min(sorted.len() - 1)];
    Metric {
        value: Some(value),
        unit: "ms",
        status: "known",
        reason: None,
        numerator: "0".into(),
        measured_n: sorted.len().to_string(),
        eligible_n: sorted.len().to_string(),
        method,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn low_support_hides_rate_but_keeps_counts() {
        let m = error_rate(2, 12);
        assert!(m.value.is_none());
        assert_eq!(m.numerator, "2");
        assert_eq!(m.eligible_n, "12");
    }

    #[test]
    fn unknown_tokens_are_not_zero() {
        let m = token_sum(0, 0, 4);
        assert!(m.value.is_none());
        assert_eq!(m.status, "unknown");
    }
}
