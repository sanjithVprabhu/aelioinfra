# Review execution evidence

Review date: 2026-10-21. These results validate selected **source repository** behavior; they are not AelioInfra tests or production performance measurements. No application implementation was added in this task.

| Check | Observed result | Artifact |
|---|---|---|
| Aelioscope contract corpus + Python exporter integration | **132 passed**, 14.60 s, exit 0 | [Successful rerun](aelioscope-tests-rerun.log), [acceptance IDs](aelioscope-acceptance.json) |
| Astrolobe ll-format, ll-wal, ll-engine, ll-query selected package suites | **62 passed, 0 failed, 0 ignored**, exit 0; includes model simulation and doc tests | [Cargo log](astrolobe-tests.log) |
| Aeliofable variant identity, durability and analytical snapshots | **42 passed**, exit 0; double-quiet pytest configuration prints progress without summary | [Successful rerun](aeliofable-tests-rerun.log) |
| OpenWit Cargo workspace metadata | Exit 0, metadata resolved with `--no-deps`; **not a compile/test** | [Metadata](openwit-metadata.json), [stderr](openwit-metadata-error.log) |
| Producer contract copy | All 9 JSON files byte-identical to source | [Source SHA-256 manifest](source-manifest.json) |

Host Rust: `rustc 1.94.0 (4a4ef493e 2026-03-02)`, Cargo `1.94.0 (85eff7c80 2026-01-15)`. Python tests used each existing repository's `.venv`; no dependency installation, live provider call or production endpoint was needed. Source working-tree states and key reviewed file digests are in the manifest.

## Commands actually run

From `/home/sanjith/AelioInfra`:

```bash
PYTHONDONTWRITEBYTECODE=1 \
AELIO_AC_RESULTS=/home/sanjith/AelioInfra/docs/evidence/aelioscope-acceptance.json \
../Aelioscope/.venv/bin/python -m pytest -q -p no:cacheprovider \
  ../Aelioscope/tests/contract/test_contract_corpus.py \
  ../Aelioscope/packages/python/tests/test_integration_export.py
```

The successful run permitted local loopback networking. The initial sandboxed attempt produced 109 passing progress marks and exporter setup errors, then failed writing its default report into the read-only source repository. [Initial log](aelioscope-tests.log). The rerun explicitly moved the report into AelioInfra and permitted the tests' loopback servers; the source repository was not edited.

```bash
cargo test --offline --locked \
  --manifest-path /tmp/aelioinfra-review-20261021/astrolobe/Cargo.toml \
  -p ll-format -p ll-wal -p ll-engine -p ll-query
```

Astrolobe's `Cargo.toml`, `Cargo.lock` and `crates/` were copied to that temporary directory first, so build output and tests did not write into the source repository. The package selection does not execute every ll-index/ll-cost/ll-text/ll-graph/server test as independent package suites. No VSS performance benchmark or power-loss drill was run.

```bash
PYTHONDONTWRITEBYTECODE=1 timeout 180 \
../AelioFable/.venv/bin/python -m pytest -q -p no:cacheprovider \
  -o faulthandler_timeout=45 \
  ../AelioFable/tests/test_variant_identity.py \
  ../AelioFable/tests/test_durability.py \
  ../AelioFable/tests/test_analytics_snapshots.py
```

The first sandboxed Fable run stalled after 11 passing progress marks and was interrupted (exit 130). [Initial log](aeliofable-tests.log). The bounded rerun with local networking allowed completed with exit 0 and 42 passing marks. This is an environment-related rerun, not evidence that the original source suite failed assertions. Fable's inherited durability tests include exception-based failpoints; these are not a substitute for the killed-process/filesystem tests required by the proposed plan.

```bash
cargo metadata --offline --locked --no-deps --format-version 1 \
  --manifest-path ../openwit-private/openwit-private/Cargo.toml
```

## Limits of this review

No full OpenWit build or production deployment was reproduced. No complete Python/Node SDK runtime matrix was rerun; the current review's SDK test count is Python only. No broad Fable browser/workflow suite was rerun. No AelioInfra throughput, recovery or isolation claim is measured because AelioInfra is not implemented.

Source audit findings are based on the referenced paths and pinned checkout, not a claim about all other branches or historical OpenWit deployments. Tests are useful reusable evidence, but extracted/ported code must pass AelioInfra-specific assertions after integration. Third-party API checks are linked in [the decisions document](../10-decisions.md).

## Final documentation readiness review

The subsequent [readiness review](../12-implementation-readiness.md) corrected design inconsistencies and synchronized the implementation notes. Its [mechanical check results](documentation-review.json) cover local links, JSON/TOML examples, acceptance references and the nine pinned contract digests. These are documentation checks, not new source-suite runs or AelioInfra runtime qualification.
