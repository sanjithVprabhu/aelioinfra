use opentelemetry_proto::tonic::common::v1::any_value::Value;
use opentelemetry_proto::tonic::common::v1::AnyValue;
use opentelemetry_proto::tonic::logs::v1::LogRecord;
use opentelemetry_proto::tonic::{
    collector::logs::v1::ExportLogsServiceRequest,
    collector::trace::v1::ExportTraceServiceRequest,
};
use prost::Message;
use thiserror::Error;

use crate::validate::{AttrVal, RawContent, RawResource, RawScope, RawSpan, RejectCode};

#[derive(Debug, Error)]
pub enum OtlpError {
    #[error("malformed protobuf")]
    Malformed,
    #[error("record limit")]
    Limit,
}

#[derive(Clone, Debug)]
pub enum DecodedRecord {
    Span {
        resource: RawResource,
        scope: RawScope,
        span: RawSpan,
    },
    Content(RawContent),
    Reject(RejectCode),
}

#[derive(Clone, Debug)]
pub struct DecodedBatch {
    pub records: Vec<DecodedRecord>,
}

pub fn decode_traces(bytes: &[u8], max_records: usize) -> Result<DecodedBatch, OtlpError> {
    let req = ExportTraceServiceRequest::decode(bytes).map_err(|_| OtlpError::Malformed)?;
    let mut records = Vec::new();
    for resource_span in req.resource_spans {
        let resource = match resource_span.resource {
            Some(r) => decode_resource(&r.attributes, r.dropped_attributes_count, None)?,
            None => return Err(OtlpError::Malformed),
        };
        for scope_span in resource_span.scope_spans {
            let scope = decode_scope(scope_span.scope.as_ref())?;
            for span in scope_span.spans {
                if records.len() >= max_records {
                    return Err(OtlpError::Limit);
                }
                records.push(decode_one_span(resource.clone(), scope.clone(), &span));
            }
        }
    }
    Ok(DecodedBatch { records })
}

pub fn decode_logs(bytes: &[u8], max_records: usize) -> Result<DecodedBatch, OtlpError> {
    let req = ExportLogsServiceRequest::decode(bytes).map_err(|_| OtlpError::Malformed)?;
    let mut records = Vec::new();
    for resource_log in req.resource_logs {
        let resource = match resource_log.resource {
            Some(r) => decode_resource(&r.attributes, r.dropped_attributes_count, None)?,
            None => return Err(OtlpError::Malformed),
        };
        for scope_log in resource_log.scope_logs {
            let scope = decode_scope(scope_log.scope.as_ref())?;
            for log in scope_log.log_records {
                if records.len() >= max_records {
                    return Err(OtlpError::Limit);
                }
                records.push(decode_one_log(resource.clone(), scope.clone(), &log));
            }
        }
    }
    Ok(DecodedBatch { records })
}

fn decode_one_span(
    resource: RawResource,
    scope: RawScope,
    span: &opentelemetry_proto::tonic::trace::v1::Span,
) -> DecodedRecord {
    let trace_id = fixed16(&span.trace_id);
    let span_id = fixed8(&span.span_id);
    let parent = fixed8(&span.parent_span_id);
    let (Ok(trace_id), Ok(span_id), Ok(parent)) = (trace_id, span_id, parent) else {
        return DecodedRecord::Reject(RejectCode::TypeMismatch);
    };
    let attributes = match attrs(&span.attributes) {
        Ok(a) => a,
        Err(code) => return DecodedRecord::Reject(code),
    };
    let status = span.status.as_ref();
    DecodedRecord::Span {
        resource,
        scope,
        span: RawSpan {
            trace_id,
            span_id,
            parent_span_id: parent,
            name: span.name.clone(),
            kind: span.kind,
            start_ns: span.start_time_unix_nano,
            end_ns: span.end_time_unix_nano,
            status_code: status.map(|s| s.code).unwrap_or(0),
            status_message: status.and_then(|s| {
                if s.message.is_empty() {
                    None
                } else {
                    Some(s.message.clone())
                }
            }),
            attributes,
            trace_state: if span.trace_state.is_empty() {
                None
            } else {
                Some(span.trace_state.clone())
            },
            flags: span.flags,
            dropped_attributes_count: span.dropped_attributes_count,
        },
    }
}

fn decode_one_log(resource: RawResource, scope: RawScope, log: &LogRecord) -> DecodedRecord {
    if log.event_name != "aelio.content" {
        return DecodedRecord::Reject(RejectCode::EnumInvalid);
    }
    let body = match log.body.as_ref().and_then(|b| b.value.as_ref()) {
        Some(Value::StringValue(s)) => s.clone(),
        _ => return DecodedRecord::Reject(RejectCode::TypeMismatch),
    };
    let attributes = match attrs(&log.attributes) {
        Ok(a) => a,
        Err(code) => return DecodedRecord::Reject(code),
    };
    DecodedRecord::Content(RawContent {
        body,
        attributes,
        resource,
        scope,
    })
}

fn decode_resource(
    attributes: &[opentelemetry_proto::tonic::common::v1::KeyValue],
    dropped: u32,
    schema_url: Option<String>,
) -> Result<RawResource, OtlpError> {
    Ok(RawResource {
        attributes: attrs(attributes).map_err(|_| OtlpError::Malformed)?,
        schema_url,
        dropped_attributes_count: dropped,
    })
}

fn decode_scope(
    scope: Option<&opentelemetry_proto::tonic::common::v1::InstrumentationScope>,
) -> Result<RawScope, OtlpError> {
    let Some(scope) = scope else {
        return Ok(RawScope {
            name: String::new(),
            version: None,
            attributes: Vec::new(),
        });
    };
    Ok(RawScope {
        name: scope.name.clone(),
        version: if scope.version.is_empty() {
            None
        } else {
            Some(scope.version.clone())
        },
        attributes: attrs(&scope.attributes).map_err(|_| OtlpError::Malformed)?,
    })
}

fn attrs(
    kvs: &[opentelemetry_proto::tonic::common::v1::KeyValue],
) -> Result<Vec<(String, AttrVal)>, RejectCode> {
    let mut out = Vec::new();
    for kv in kvs {
        if out.iter().any(|(k, _)| k == &kv.key) {
            return Err(RejectCode::TypeMismatch);
        }
        let value = kv
            .value
            .as_ref()
            .ok_or(RejectCode::TypeMismatch)?;
        out.push((kv.key.clone(), any_to_attr(value)?));
    }
    Ok(out)
}

fn any_to_attr(value: &AnyValue) -> Result<AttrVal, RejectCode> {
    match value.value.as_ref().ok_or(RejectCode::TypeMismatch)? {
        Value::StringValue(s) => Ok(AttrVal::String(s.clone())),
        Value::BoolValue(b) => Ok(AttrVal::Bool(*b)),
        Value::IntValue(i) => Ok(AttrVal::Int(*i)),
        Value::DoubleValue(d) => {
            if !d.is_finite() {
                return Err(RejectCode::TypeMismatch);
            }
            Ok(AttrVal::Double(*d))
        }
        Value::BytesValue(b) => Ok(AttrVal::Bytes(b.clone())),
        Value::ArrayValue(arr) => {
            let mut items = Vec::new();
            for v in &arr.values {
                items.push(attr_to_json(&any_to_attr(v)?)?);
            }
            Ok(AttrVal::Json(
                serde_json::to_string(&items).map_err(|_| RejectCode::TypeMismatch)?,
            ))
        }
        Value::KvlistValue(_) | Value::StringValueStrindex(_) => Err(RejectCode::TypeMismatch),
    }
}

fn attr_to_json(v: &AttrVal) -> Result<serde_json::Value, RejectCode> {
    Ok(match v {
        AttrVal::String(s) => serde_json::Value::String(s.clone()),
        AttrVal::Bool(b) => serde_json::Value::Bool(*b),
        AttrVal::Int(i) => serde_json::Value::Number((*i).into()),
        AttrVal::Double(d) => serde_json::Number::from_f64(*d)
            .map(serde_json::Value::Number)
            .ok_or(RejectCode::TypeMismatch)?,
        AttrVal::Bytes(_) => return Err(RejectCode::TypeMismatch),
        AttrVal::Json(j) => serde_json::from_str(j).map_err(|_| RejectCode::TypeMismatch)?,
    })
}

fn fixed16(bytes: &[u8]) -> Result<[u8; 16], ()> {
    bytes.try_into().map_err(|_| ())
}

fn fixed8(bytes: &[u8]) -> Result<[u8; 8], ()> {
    if bytes.is_empty() {
        return Ok([0; 8]);
    }
    bytes.try_into().map_err(|_| ())
}
