# RC2 library audit

Audited commit: `5881f8a`, on 2026-09-05. Scope: the current Rust v0.2 implementation, its public reader/writer APIs, framing and decoding, recovery, tests, and release configuration. Legacy Python was not audited. No library source was changed during the original audit.

**Follow-up:** findings 1–4 have now been fixed and covered by `tests/rc2_regressions.rs`. The findings below preserve the original audit evidence. Refresh now revalidates the committed prefix; see the unreleased changelog for the performance change.

Recommendation: address findings 1–3 before RC2. Finding 4 is a strict-validation compatibility issue worth fixing before freezing the format's acceptance rules. The checked-in tests pass, but four additional reproductions confirm behaviors those tests do not cover.

## Confirmed correctness findings

### 1. P1 — Snapshot reads silently adopt an atomically replaced file

Locations: `rust/read/reader.rs:668`, `rust/read/scan.rs:374`, and `rust/validate/full.rs:17`.

`read_block` opens the stored path again without checking its identity. A scan does the same when its first candidate block is reached. Frame checksums establish that the newly opened bytes are internally valid; they do not establish that those bytes belong to the original snapshot.

Reproduction: write a one-row file containing `11`; open a reader; atomically replace the path with a valid same-schema, same-length file containing `99`. Both `read_block(0)` and a new scan return `99`. Calling `refresh()` on that same reader correctly returns `FileReplaced`.

Impact: an existing reader can return another file's values under its original schema and block metadata. Full validation shares this reopening path, contradicting its comment that replacement necessarily produces a checksum or read error. Cached primary bounds can also cause scans to prune before checking the current file.

Suggested correction: retain the original file handle for snapshot reads, or validate identity from the actual handle opened for decoding and reject a mismatch. Use the same handle to capture identity and discover metadata at initial open/refresh; the current separate path metadata/open operations also leave a race. Define how same-inode rewrites are handled separately, as in finding 2.

Regression coverage: same-sized replacement before `read_block`, before the first scan item, and before a fully pruned scan; replacement with the same schema ID but different schema meaning; verify that readers never silently adopt new values.

### 2. P1 — Refresh's last-frame anchor does not identify the committed prefix

Location: `rust/read/reader.rs:526`.

`expect_own_committed_bytes` compares only the last committed trailer. An earlier frame can change while this trailer remains identical. This requires neither a CRC collision nor a malformed file.

Reproduction: open a file with two single-row blocks `[11]`, `[22]`. Overwrite that same inode with a valid file containing `[99]`, `[22]`, `[33]`. The schema and second frame are byte-identical, so refresh succeeds and reports one added block. Reading the first old block now returns `99`.

Impact: the claimed protection against in-place truncate-and-rewrite does not hold for multi-block snapshots. The reader can retain metadata from one prefix and extend it from another. The no-growth shortcut also skips prologue/schema comparison.

Suggested correction: explicitly choose the supported guarantee. If arbitrary in-place rewrites must be detected, retain sufficient prefix fingerprints and revalidate the committed prefix, accepting the cost. A final trailer alone cannot establish that guarantee. If external rewriting is outside the contract, document that limitation consistently and remove the unconditional replacement-detection claims. A generation identifier could help distinguish fresh writer-created files, but would not prove unchanged prefix contents by itself.

Regression coverage: change only an early frame while retaining the final old frame, both with and without file growth; include altered primary bounds and row counts.

### 3. P2 — Encoding failures do not poison the writer

Location: `rust/write/writer.rs:678`.

The `?` on `build_data_frame_with_statistics` returns an encoding error without setting `poisoned`. Buffered rows remain in the writer. This conflicts with the failed-publication contract on `append` and the fixed-transform behavior stated in `CHANGELOG.md`.

Reproduction: use `Fixed(DeltaOfDelta)`, append `[7]`, then flush. Flush returns `InvalidArgument` because delta-of-delta needs two values. Append `[8]` and finish: both operations succeed, publishing `[7, 8]`. The supposedly failed publication can therefore be completed by later work instead of making subsequent operations return `Poisoned`.

Impact: callers cannot rely on the documented failure state. Retrying/replacing data after an encoding error can retain rows they assumed would never be published. A transform incompatible with its buffered values can also leave the writer repeatedly returning the original error.

Suggested correction: make encoding/publication failures transition to the documented poisoned state, while preserving already committed blocks and accounting. Keep validation errors detected before buffering non-poisoning. Add tests of the *next* operation after a fixed-transform failure; the existing fixed-policy test checks only the initial error.

### 4. P2 — Full validation accepts a non-minimum frame-of-reference base

Location: `rust/codec/transform.rs:125`; format requirement: `spec/v0.2/format_v0.2.md`, section 9.3.

The decoder reconstructs `base + offset` and checks representability, but never establishes that the base is the block minimum.

Reproduction: construct a valid checksummed one-element stream with base `0`, packed width `1`, and offset `1`. The value decodes as `1`, and full validation succeeds even though the declared base is not the minimum.

Impact: strict full validation accepts a stream that violates the specified transform. This is a conformance gap, not observed value loss. A different strict implementation may reject a file this library certifies.

Suggested correction: require at least one zero offset for nonempty frame-of-reference streams, or explicitly relax the format requirement if arbitrary lower bases are intended. Add this case to independent decoder fixtures.

## Release and improvement items

- **P3 — All-features Clippy fails.** `benchmarks/v0.2/3_clickbench_hits/clickbench_hits_benchmark.rs:499` uses `20260818_03`, triggering `clippy::inconsistent_digit_grouping` under `-D warnings`. CI's Clippy command omits `--all-features`, so it misses this target. Fix the literal and cover the optional examples in CI.
- **P3 — Packaged benchmark examples are incomplete.** `Cargo.toml` declares `tsbs_iot_benchmark` and `clickbench_hits_benchmark`, but its include list excludes their Rust files. `cargo package --offline --no-verify` emits warnings and removes those example targets from the normalized manifest. Packaging itself succeeds; the library is not broken. Include the files or explicitly document those benchmarks as checkout-only.
- **Range-filter memory accounting needs tightening.** `rust/read/scan.rs:194` allocates row indices and copies arrays through `RecordBatch::slice`/`take` after the decoder's budget has finished. Those allocations are outside both decoded-byte allowances. Return the existing batch when every row matches; charge filtering allocations and use fallible allocation paths when copies are needed. This is a source-inspection finding; no out-of-memory stress test was run.
- **Wide projections have quadratic metadata work.** `StreamOwners::owner_of` linearly searches columns for each selected stream, and selected-column membership also uses linear searches. `Reader::selected_column_ids` similarly deduplicates with `Vec::contains`. Build a stream-owner index and a selection bitmap/set once per block or plan. Benchmark narrow projections and full scans on schemas with thousands of columns before changing it; no performance numbers are claimed here.
- **Strengthen fuzzing beyond checksum gates.** The read fuzzer supplies arbitrary bytes through multiple CRC-checked envelopes. Add a structured mutation/round-trip target that repairs framing checksums and directly reaches stream transforms, plus writer lifecycle cases involving failed encoding, flush, append, and finish. This complements the current corruption tests and would make the confirmed gaps easier to exercise.

## Verification

Run locally on macOS with the available stable toolchain, using cached dependencies:

| Check | Result |
|---|---|
| `cargo test --all-targets --features test-fixtures` | Passed |
| `cargo test --all-targets --all-features --offline` | 560 passed |
| `cargo test --all-targets --no-default-features --offline` | 549 passed |
| `cargo test --doc --offline` | 11 passed |
| `rustup run 1.85.0 cargo check --all-targets --offline` | Passed |
| `cargo fmt --all --check` | Passed |
| `RUSTDOCFLAGS='-D warnings' cargo doc --no-deps --offline` | Passed |
| `cargo clippy --all-targets --all-features --offline -- -D warnings` | Failed on the benchmark literal above |
| `cargo package --offline --no-verify` | Succeeded with the two omitted-example warnings |
| Additional audit reproductions | All four observed behaviors reproduced |

The package was inspected but its verification build was not run. Windows/Linux runtime behavior, network filesystems, crash/power-loss behavior, prolonged fuzzing, and dependency vulnerability analysis were not independently tested in this audit.

## Reproductions

`repro.rs` now runs the permanent regression tests for the corrected behavior. Run from the repository root:

```sh
cargo build --lib --offline
CARGO_MANIFEST_DIR="$PWD" rustc --edition=2024 --test audits/rc2/repro.rs \
  --extern acta=target/debug/libacta.rlib -L dependency=target/debug/deps \
  -o /tmp/acta_rc2_audit
/tmp/acta_rc2_audit --nocapture
```

The same coverage runs in the normal suite with `cargo test --test rc2_regressions`.
