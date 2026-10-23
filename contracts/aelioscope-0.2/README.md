# Pinned producer contract

Byte-preserving copy of `contracts/schema/` and `contracts/fixtures/` from Aelioscope commit `1f8cf533ad643d47caf0a1d8803d9e8a9e25c935`, inspected 2026-10-21. This is the server compatibility input, not a new or modified SDK contract.

`schema/0.2/fields.json` defines allowed fields/types/enums. Fixtures cover canonical JSON/hash vectors, envelope mutations, config, redaction, provider echo equivalence, streams and usage. Some fixtures concern producer behavior rather than direct server decoding; retain them as provenance and shared semantic tests.

Use the fixture source digests in [the source manifest](../../docs/evidence/source-manifest.json). Future updates must record source revision, byte diff and compatibility impact. Do not rewrite goldens to accommodate a server implementation bug. Rust receiver-specific additions belong in a separate `fixtures/infra/` directory when implemented.

Original ownership and licensing remain with the source project; verify applicable notices before distributing copied implementation or fixtures outside the owner's projects. No source implementation was copied into the proposed runtime in this documentation task.
