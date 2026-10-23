use infra_model::LlmFields;
use rust_decimal::Decimal;
use serde::Serialize;
use std::str::FromStr;

#[derive(Clone, Debug)]
pub struct RateCard {
    pub provider: String,
    pub model: String,
    pub currency: String,
    pub version: String,
    pub input_per_million: Decimal,
    pub cache_read_per_million: Option<Decimal>,
    pub cache_write_per_million: Option<Decimal>,
    pub output_per_million: Decimal,
}

#[derive(Clone, Debug, Serialize)]
pub struct PricedSpan {
    pub status: &'static str,
    pub subtotal: Option<String>,
    pub currency: Option<String>,
    pub version: String,
    pub missing: Vec<String>,
}

pub fn price_span(llm: &LlmFields, card: Option<&RateCard>) -> PricedSpan {
    let Some(card) = card else {
        return PricedSpan {
            status: "unknown",
            subtotal: None,
            currency: None,
            version: "none".into(),
            missing: vec!["rate_card".into()],
        };
    };
    if llm.usage_status != "reported" {
        return PricedSpan {
            status: "unknown",
            subtotal: None,
            currency: Some(card.currency.clone()),
            version: card.version.clone(),
            missing: vec!["usage".into()],
        };
    }
    let mut missing = Vec::new();
    let mut total = Decimal::ZERO;
    let mut any = false;
    if let Some(tokens) = llm.input_tokens {
        total += component(tokens, card.input_per_million);
        any = true;
    } else {
        missing.push("input".into());
    }
    if let Some(tokens) = llm.output_tokens {
        total += component(tokens, card.output_per_million);
        any = true;
    } else {
        missing.push("output".into());
    }
    if let Some(tokens) = llm.cache_read_tokens {
        match card.cache_read_per_million {
            Some(rate) => {
                total += component(tokens, rate);
                any = true;
            }
            None => missing.push("cache_read_rate".into()),
        }
    }
    if let Some(tokens) = llm.cache_write_tokens {
        match card.cache_write_per_million {
            Some(rate) => {
                total += component(tokens, rate);
                any = true;
            }
            None => missing.push("cache_write_rate".into()),
        }
    }
    let status = if missing.is_empty() && any {
        "known"
    } else if any {
        "partial"
    } else {
        "unknown"
    };
    PricedSpan {
        status,
        subtotal: if any { Some(total.to_string()) } else { None },
        currency: Some(card.currency.clone()),
        version: card.version.clone(),
        missing,
    }
}

fn component(tokens: u64, per_million: Decimal) -> Decimal {
    let million = Decimal::from_str("1000000").unwrap_or(Decimal::ONE);
    Decimal::from(tokens) * per_million / million
}

#[cfg(test)]
mod tests {
    use super::*;
    use infra_model::LlmFields;

    fn llm(input: Option<u64>, output: Option<u64>) -> LlmFields {
        LlmFields {
            provider: "openai".into(),
            api: "openai.chat_completions".into(),
            request_model: "gpt".into(),
            response_model: None,
            response_id: None,
            previous_response_id: None,
            request_stream: false,
            temperature: None,
            top_p: None,
            max_tokens: None,
            tool_choice: None,
            prompt_id: None,
            prompt_version: None,
            finish_reason: None,
            finish_reason_raw: None,
            response_status: None,
            ttft_ms: None,
            tool_calls_count: None,
            input_hashes: vec![],
            output_hashes: Some(vec![]),
            tool_defs_hash: None,
            chain_parent: None,
            chain_self: None,
            chain_alternatives: None,
            retry_attempt: None,
            retry_source: None,
            usage_status: "reported".into(),
            input_tokens: input,
            output_tokens: output,
            cache_read_tokens: None,
            cache_write_tokens: None,
            reasoning_tokens: None,
            usage_raw: None,
        }
    }

    #[test]
    fn decimal_price_does_not_invent_zero() {
        let card = RateCard {
            provider: "openai".into(),
            model: "gpt".into(),
            currency: "USD".into(),
            version: "2026-10".into(),
            input_per_million: Decimal::from_str("2.5").unwrap(),
            cache_read_per_million: None,
            cache_write_per_million: None,
            output_per_million: Decimal::from_str("10").unwrap(),
        };
        let priced = price_span(&llm(Some(1_000_000), Some(0)), Some(&card));
        assert_eq!(priced.subtotal.as_deref(), Some("2.5"));
        let unknown = price_span(&llm(None, None), Some(&card));
        assert_eq!(unknown.status, "unknown");
        assert!(unknown.subtotal.is_none());
    }
}
