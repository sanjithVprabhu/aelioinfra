//! Identifiers, stored records, configuration, and Arrow schemas.

mod codec;
mod config;
mod ids;
mod records;
mod schema;

pub use codec::{CodecError, decode_versioned, encode_versioned};
pub use config::{Config, ConfigError, OidcConfig, StorageMode, parse_duration, parse_size};
pub use ids::{Id8, Id16, KeyKind, ParseIdError, content_id, observation_id, span_record_id};
pub use records::{
    Availability, BodyState, CaseSummaryV1, ContentRecord, ExtraAttr, LlmFields, ObservationRecord,
    SpanRecord, ToolFields,
};
pub use schema::{NORMALIZER_VERSION, content_observations_schema, contents_schema, spans_schema};

pub const STORAGE_SCHEMA: u16 = 1;
pub const CODEC_V1: u8 = 1;
