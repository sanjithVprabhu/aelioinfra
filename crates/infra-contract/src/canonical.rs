//! RFC 8785 canonicalization with the producer’s unsafe-integer rules.
//!
//! Object keys sort by UTF-16 code units. Numbers use ECMAScript serialization
//! (`ryu-js`). Integer literals outside ±(2^53−1), and floats whose ES6 form is
//! such an integer, are rejected. Duplicate keys and lone surrogates are rejected.

use ryu_js::Buffer;
use thiserror::Error;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum CanonicalError {
    #[error("invalid json")]
    Invalid,
    #[error("duplicate key")]
    DuplicateKey,
    #[error("unsafe number")]
    UnsafeNumber,
    #[error("nonfinite number")]
    NonFinite,
    #[error("lone surrogate")]
    LoneSurrogate,
    #[error("depth exceeded")]
    Depth,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Json {
    Null,
    Bool(bool),
    Number(f64),
    String(String),
    Array(Vec<Json>),
    Object(Vec<(String, Json)>),
}

pub fn parse_json(input: &str) -> Result<Json, CanonicalError> {
    let (value, rest) = parse_value(input.trim(), 0)?;
    if !rest.trim().is_empty() {
        return Err(CanonicalError::Invalid);
    }
    Ok(value)
}

pub fn canonicalize(input: &str) -> Result<String, CanonicalError> {
    let value = parse_json(input)?;
    let mut out = String::new();
    write_json(&value, &mut out)?;
    Ok(out)
}

fn write_json(value: &Json, out: &mut String) -> Result<(), CanonicalError> {
    match value {
        Json::Null => out.push_str("null"),
        Json::Bool(true) => out.push_str("true"),
        Json::Bool(false) => out.push_str("false"),
        Json::Number(n) => {
            if !n.is_finite() {
                return Err(CanonicalError::NonFinite);
            }
            let mut buf = Buffer::new();
            let formatted = buf.format(*n);
            if unsafe_integer_text(formatted) {
                return Err(CanonicalError::UnsafeNumber);
            }
            out.push_str(formatted);
        }
        Json::String(s) => push_escaped(s, out),
        Json::Array(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_json(item, out)?;
            }
            out.push(']');
        }
        Json::Object(entries) => {
            let mut ordered = entries.clone();
            ordered.sort_by(|a, b| utf16_cmp(&a.0, &b.0));
            out.push('{');
            for (i, (k, v)) in ordered.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                push_escaped(k, out);
                out.push(':');
                write_json(v, out)?;
            }
            out.push('}');
        }
    }
    Ok(())
}

fn unsafe_integer_text(formatted: &str) -> bool {
    let digits = formatted.strip_prefix('-').unwrap_or(formatted);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return false;
    }
    let max = "9007199254740991";
    digits.len() > max.len() || (digits.len() == max.len() && digits > max)
}

fn utf16_cmp(a: &str, b: &str) -> std::cmp::Ordering {
    let aa: Vec<u16> = a.encode_utf16().collect();
    let bb: Vec<u16> = b.encode_utf16().collect();
    aa.cmp(&bb)
}

fn push_escaped(s: &str, out: &mut String) {
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{0008}' => out.push_str("\\b"),
            '\u{000c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                out.push_str(&format!("\\u{:04x}", c as u32));
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

fn parse_value(input: &str, depth: usize) -> Result<(Json, &str), CanonicalError> {
    if depth > 64 {
        return Err(CanonicalError::Depth);
    }
    let s = skip_ws(input);
    let mut chars = s.chars();
    match chars.next() {
        Some('n') => expect_lit(s, "null").map(|r| (Json::Null, r)),
        Some('t') => expect_lit(s, "true").map(|r| (Json::Bool(true), r)),
        Some('f') => expect_lit(s, "false").map(|r| (Json::Bool(false), r)),
        Some('"') => {
            let (text, rest) = parse_string(s)?;
            Ok((Json::String(text), rest))
        }
        Some('[') => parse_array(&s[1..], depth),
        Some('{') => parse_object(&s[1..], depth),
        Some('-') | Some('0'..='9') => parse_number(s),
        _ => Err(CanonicalError::Invalid),
    }
}

fn expect_lit<'a>(s: &'a str, lit: &str) -> Result<&'a str, CanonicalError> {
    s.strip_prefix(lit).ok_or(CanonicalError::Invalid)
}

fn skip_ws(s: &str) -> &str {
    s.trim_start_matches([' ', '\n', '\r', '\t'])
}

fn parse_array(input: &str, depth: usize) -> Result<(Json, &str), CanonicalError> {
    let mut rest = skip_ws(input);
    let mut items = Vec::new();
    if rest.starts_with(']') {
        return Ok((Json::Array(items), &rest[1..]));
    }
    loop {
        let (value, next) = parse_value(rest, depth + 1)?;
        items.push(value);
        rest = skip_ws(next);
        if rest.starts_with(',') {
            rest = skip_ws(&rest[1..]);
            continue;
        }
        if rest.starts_with(']') {
            return Ok((Json::Array(items), &rest[1..]));
        }
        return Err(CanonicalError::Invalid);
    }
}

fn parse_object(input: &str, depth: usize) -> Result<(Json, &str), CanonicalError> {
    let mut rest = skip_ws(input);
    let mut entries = Vec::new();
    if rest.starts_with('}') {
        return Ok((Json::Object(entries), &rest[1..]));
    }
    loop {
        rest = skip_ws(rest);
        if !rest.starts_with('"') {
            return Err(CanonicalError::Invalid);
        }
        let (key, next) = parse_string(rest)?;
        if entries.iter().any(|(k, _)| k == &key) {
            return Err(CanonicalError::DuplicateKey);
        }
        rest = skip_ws(next);
        if !rest.starts_with(':') {
            return Err(CanonicalError::Invalid);
        }
        let (value, next) = parse_value(&rest[1..], depth + 1)?;
        entries.push((key, value));
        rest = skip_ws(next);
        if rest.starts_with(',') {
            rest = &rest[1..];
            continue;
        }
        if rest.starts_with('}') {
            return Ok((Json::Object(entries), &rest[1..]));
        }
        return Err(CanonicalError::Invalid);
    }
}

fn parse_string(input: &str) -> Result<(String, &str), CanonicalError> {
    let s = input
        .strip_prefix('"')
        .ok_or(CanonicalError::Invalid)?;
    let bytes = s.as_bytes();
    let mut i = 0;
    let mut out = String::new();
    while i < bytes.len() {
        match bytes[i] {
            b'"' => return Ok((out, &s[i + 1..])),
            b'\\' => {
                i += 1;
                if i >= bytes.len() {
                    return Err(CanonicalError::Invalid);
                }
                match bytes[i] {
                    b'"' => out.push('"'),
                    b'\\' => out.push('\\'),
                    b'/' => out.push('/'),
                    b'b' => out.push('\u{0008}'),
                    b'f' => out.push('\u{000c}'),
                    b'n' => out.push('\n'),
                    b'r' => out.push('\r'),
                    b't' => out.push('\t'),
                    b'u' => {
                        let (ch, consumed) = decode_u(s, i - 1)?;
                        out.push(ch);
                        i = consumed;
                        continue;
                    }
                    _ => return Err(CanonicalError::Invalid),
                }
                i += 1;
            }
            b if b < 0x20 => return Err(CanonicalError::Invalid),
            _ => {
                let ch = s[i..].chars().next().ok_or(CanonicalError::Invalid)?;
                out.push(ch);
                i += ch.len_utf8();
            }
        }
    }
    Err(CanonicalError::Invalid)
}

fn decode_u(s: &str, slash: usize) -> Result<(char, usize), CanonicalError> {
    // slash points at '\\' of \uXXXX. Return char and index after the escape.
    let bytes = s.as_bytes();
    let hex_at = slash + 2;
    let unit = hex4(bytes, hex_at)?;
    if (0xDC00..=0xDFFF).contains(&unit) {
        return Err(CanonicalError::LoneSurrogate);
    }
    if (0xD800..=0xDBFF).contains(&unit) {
        let next = hex_at + 4;
        if bytes.get(next) != Some(&b'\\') || bytes.get(next + 1) != Some(&b'u') {
            return Err(CanonicalError::LoneSurrogate);
        }
        let low = hex4(bytes, next + 2)?;
        if !(0xDC00..=0xDFFF).contains(&low) {
            return Err(CanonicalError::LoneSurrogate);
        }
        let cp = 0x10000 + (((unit as u32 - 0xD800) << 10) | (low as u32 - 0xDC00));
        let ch = char::from_u32(cp).ok_or(CanonicalError::LoneSurrogate)?;
        return Ok((ch, next + 6));
    }
    let ch = char::from_u32(u32::from(unit)).ok_or(CanonicalError::Invalid)?;
    Ok((ch, hex_at + 4))
}

fn hex4(bytes: &[u8], at: usize) -> Result<u16, CanonicalError> {
    if at + 4 > bytes.len() {
        return Err(CanonicalError::Invalid);
    }
    let txt = std::str::from_utf8(&bytes[at..at + 4]).map_err(|_| CanonicalError::Invalid)?;
    u16::from_str_radix(txt, 16).map_err(|_| CanonicalError::Invalid)
}

fn parse_number(input: &str) -> Result<(Json, &str), CanonicalError> {
    let bytes = input.as_bytes();
    let mut i = 0;
    if bytes.first() == Some(&b'-') {
        i = 1;
    }
    if i >= bytes.len() {
        return Err(CanonicalError::Invalid);
    }
    let start_digits = i;
    if bytes[i] == b'0' {
        i += 1;
    } else if bytes[i].is_ascii_digit() {
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
    } else {
        return Err(CanonicalError::Invalid);
    }
    let mut frac = false;
    let mut exp = false;
    if i < bytes.len() && bytes[i] == b'.' {
        frac = true;
        i += 1;
        let fs = i;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        if i == fs {
            return Err(CanonicalError::Invalid);
        }
    }
    if i < bytes.len() && (bytes[i] == b'e' || bytes[i] == b'E') {
        exp = true;
        i += 1;
        if i < bytes.len() && (bytes[i] == b'+' || bytes[i] == b'-') {
            i += 1;
        }
        let es = i;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        if i == es {
            return Err(CanonicalError::Invalid);
        }
    }
    let token = &input[..i];
    if !frac && !exp {
        let digits = token.strip_prefix('-').unwrap_or(token);
        if digits.len() > 1 && digits.starts_with('0') {
            return Err(CanonicalError::Invalid);
        }
        if unsafe_integer_text(if token.starts_with('-') {
            token
        } else {
            digits
        }) || unsafe_integer_text(digits)
        {
            return Err(CanonicalError::UnsafeNumber);
        }
    }
    let n: f64 = token.parse().map_err(|_| CanonicalError::Invalid)?;
    if !n.is_finite() {
        return Err(CanonicalError::NonFinite);
    }
    let mut buf = Buffer::new();
    let formatted = buf.format(n);
    if unsafe_integer_text(formatted) {
        return Err(CanonicalError::UnsafeNumber);
    }
    // Keep the f64; rendering happens later and must match this check.
    let _ = start_digits;
    Ok((Json::Number(n), &input[i..]))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pinned_jcs_corpus() {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../contracts/aelioscope-0.2/fixtures/canonical/jcs.json"
        );
        let text = std::fs::read_to_string(path).unwrap();
        let doc: serde_json::Value = serde_json::from_str(&text).unwrap();
        for case in doc["cases"].as_array().unwrap() {
            let name = case["name"].as_str().unwrap();
            let input = case["input"].as_str().unwrap();
            let result = canonicalize(input);
            if case.get("error").and_then(|v| v.as_bool()) == Some(true) {
                assert!(result.is_err(), "{name} should fail, got {result:?}");
            } else {
                let got = result.unwrap_or_else(|e| panic!("{name}: {e}"));
                let expect = case["canonical"].as_str().unwrap();
                assert_eq!(got, expect, "{name}");
                let (short, _, presented) = crate::content_short_and_full(got.as_bytes());
                assert_eq!(presented, case["hash"].as_str().unwrap(), "{name}");
                assert_eq!(got.len(), case["utf8_bytes"].as_u64().unwrap() as usize);
                let _ = short;
            }
        }
    }
}
