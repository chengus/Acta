# RC3 audit and backlog

Baseline commit: `c4111b1` (`0.1.0-alpha.2`, RC2), recorded on 2026-12-04.
Scope: broader Rust library, wire-format conformance edge cases, memory-budget hardening, CLI ergonomics, performance, fuzzing, and documentation items deferred from RC2 (`0.1.0-alpha.2`) to RC3.

---

## 1. Correctness & Format Conformance

### 1.1 P2 — `Writer::append` can partially buffer or publish before rejecting an oversize row
- **Locations:** `rust/write/writer.rs:483-520`, `rust/write/input.rs:202-216`
- **Problem:** `Writer::append` documents that batch-shape and value `ErrorKind::InvalidArgument` failures leave the writer untouched before anything is buffered. However, `validate_batch_input` only checks `value.len() <= u32::MAX` rather than whether each individual row fits within `Limits::default()` block limits. For a multi-row batch whose first row fits and whose later row exceeds the largest allowable block (e.g., > 4 GiB payload or wide `fixed_binary` statistics exceeding the 64 MiB header limit), row 0 is pushed into `self.buffer` (and may publish a block to disk) before `fitting_prefix` returns `Err(InvalidArgument)`.
- **Impact:** Callers relying on the pre-buffering guarantee for `InvalidArgument` can be left with a partially accepted batch still in `self.buffer` (or already written on disk) without the writer being poisoned.
- **Suggested fix:** Pre-check single-row writability for every row in `batch` (against an empty block's format limits under `self.options.statistics`) before mutating `self.buffer` or publishing.
- **Test coverage:** Append a 2-row batch `[valid_row, oversize_row]` to both an empty and non-empty writer; assert `InvalidArgument` and verify `writer.accounting()` and on-disk file length are unchanged.

### 1.2 P2 — `boolean_rle` does not reject non-zero unused padding bits in `run_values`
- **Location:** `rust/codec/transform.rs:413-476`
- **Spec reference:** `spec/v0.2/format_v0.2.md`, sections 2 and 9.7
- **Problem:** Both `raw_booleans` (`rust/codec/transform.rs:389-391`) and `BitUnpacker::new` (`rust/codec/transform.rs:318-320`) verify that unused high bits in the final packed byte are zero. `boolean_rle` slices `run_values` (`ceil(run_count / 8)` bytes) without checking `run_count % 8 != 0 && run_values[value_bytes - 1] & (u8::MAX << (run_count % 8)) != 0`.
- **Impact:** Strict full validation accepts non-canonical `boolean_rle` streams with dirty padding bits that another strict decoder may reject.
- **Suggested fix:** Add the unused-high-bits check on `run_values` when `run_count % 8 != 0`, returning `ErrorKind::Corruption`.
- **Test coverage:** Construct a 1-run `boolean_rle` stream with `run_values = [0b1000_0001]` and assert `read_block` and `ValidationLevel::Full` reject it as `Corruption`.

### 1.3 P2 — `BitUnpacker::new` accepts non-zero bit widths on 0-element streams
- **Location:** `rust/codec/transform.rs:278-328`
- **Spec reference:** `spec/v0.2/format_v0.2.md`, sections 9.2 and 9.5
- **Problem:** When `count == 0`, `bit_count = 0` and `byte_count = 0`, so `BitUnpacker::new(&[64], 0, what)` succeeds for any width `1..=64` (for example, a 2-element `delta_of_delta` stream whose trailing 0-element bit-packed section declares width `64` instead of `0`).
- **Impact:** Strict full validation accepts non-canonical zero-element bit-packed headers.
- **Suggested fix:** Decide whether `count == 0` must require `width == 0` (matching the writer's `[0]` output) and, if so, reject `count == 0 && width != 0` with `ErrorKind::Corruption` (and clarify in section 9.2/9.5 if needed).
- **Test coverage:** Test a 2-element `delta_of_delta` stream with trailing width byte `1` and `64` under `read_block` and `ValidationLevel::Full`.

### 1.4 P2 — Non-Unix / non-Windows `FileIdentity::Other` breaks after any normal append
- **Location:** `rust/read/identity.rs:40-54`
- **Problem:** On targets that are neither `unix` nor `windows`, `FileIdentity::Other` captures `(metadata.len(), metadata.modified())`. Any normal append updates both fields, causing `expect_unchanged` to fail with `ErrorKind::FileReplaced` on subsequent `Reader::refresh`, `Reader::read_block`, and `Reader::scan` calls.
- **Impact:** Live tailing, refresh, and post-append snapshot reads are broken on non-Unix/non-Windows targets (e.g., WASI).
- **Suggested fix:** On `Other` targets, do not include mutable `length` or `modified` in `FileIdentity` (or make `FileIdentity::Other` a no-op unit identity and rely solely on the prefix/schema/block fingerprint checks, which already detect in-place rewrites and replacements).

---

## 2. Memory Budgets, DoS Hardening & CLI

### 2.1 P2 — Range-filter allocations bypass `Budget` / `ScanBudget` and are infallible
- **Locations:** `rust/read/scan.rs:194-228`, `rust/batch.rs:98-124`, `rust/array.rs:361-539`
- **Problem:** `ScanPlan::filter_batch` allocates row indices and copies column arrays via `RecordBatch::slice` / `RecordBatch::take` after decoding finishes. Those allocations are infallible (`to_vec()` / `collect()`), are not charged against `Limits::max_decoded_block_bytes` or `Limits::max_decoded_scan_bytes`, and copy the entire batch even when every row matches (`first == 0 && last == batch.row_count()` or `indices.len() == batch.row_count()`).
- **Impact:** Under tight `Limits`, a range-filtered scan can allocate up to 2× the configured decoded-byte allowance and abort on OOM instead of returning `ErrorKind::ResourceLimit`.
- **Suggested fix:**
  1. Fast-path returning `Ok(Some(batch))` with zero copies when all rows match.
  2. Charge estimated copied bytes against `Budget` / `ScanBudget` and use fallible `try_reserve_exact` paths in `try_slice` / `try_take` when copying is required.

### 2.2 P3 — Unbounded decimal formatting width and zero-scaling quirk in `acta head`
- **Location:** `rust/bin/acta/head.rs:67-97`
- **Problem:**
  1. `format_value` does not pass `decimal_text(unscaled, scale)` through `elided()`, unlike strings and binary values. A valid v0.2 file with `decimal64(precision=1, scale=-32768)` expands every cell to 32 KiB+ and pads the entire table column to that width.
  2. `decimal_text(0, -1000)` produces `"0000...000"` (1,001 zeros) instead of `"0"`.
- **Suggested fix:** Handle `unscaled == 0` cleanly when `scale <= 0` (or format without trailing zeros when `unscaled == 0` and `scale <= 0`), and pass `decimal_text` output through `elided()` (or avoid allocating the full repeated-zero string when `scale.unsigned_abs() > MAX_CELL_CHARACTERS`).

### 2.3 P3 — Minor CLI argument parsing edge cases in `acta`
- **Location:** `rust/bin/acta/main.rs:45-97`
- **Problem:**
  1. `acta inspect -h` / `acta inspect --help` treats `-h` as the file path instead of printing usage.
  2. `acta head` rejects any filename starting with `-` and does not recognize `--` as end-of-options.
- **Suggested fix:** Handle `-h` / `--help` in `inspect_command` and support `--` in both `inspect_command` and `head_command`.

---

## 3. Performance & Scalability

### 3.1 P2 — `Reader::refresh` / `Tail` revalidates the entire committed prefix on every poll
- **Locations:** `rust/read/reader.rs:352-397`, `rust/read/tail.rs:124-144`
- **Context:** RC2 (`0.1.0-alpha.2`) intentionally chose full-prefix revalidation on every `refresh()` to guarantee detection of in-place rewrites that preserve the final frame.
- **Impact:** Every `refresh()`—including no-growth polls in `Tail::poll_next()`—reads and checksums all committed bytes from offset 0 (`O(file_size)` per poll, `O(N^2)` total bytes read while tailing `N` appended blocks). On multi-gigabyte time-series files this makes high-frequency polling impractical.
- **Suggested directions for RC3:**
  - Offer an explicit refresh/verification mode (e.g., incremental `O(new bytes)` refresh for append-only workflows where external in-place rewriting of committed bytes is out of contract, alongside a strict full-prefix revalidation mode), **or**
  - Explore OS-supported/format-level options once checkpoint frames or file generations are considered in a future format version.

### 3.2 P3 — Quadratic metadata work on wide schemas during projected reads
- **Locations:** `rust/format/data_frame.rs:448-491`, `rust/read/reader.rs:719-735`
- **Problem:** `StreamOwners::owner_of` linearly searches `columns` for every stream, `is_selected` linearly searches `selected_column_ids`, and `Reader::selected_column_ids` deduplicates with `Vec::contains`.
- **Suggested fix:** Build a stream-to-column owner lookup (or walk columns' contiguous stream ranges in order) and a `HashSet`/bitmap for selected column IDs once per block or plan. Benchmark narrow projections and full scans on schemas with thousands of columns.

---

## 4. Fuzzing & Testing

### 4.1 P3 — Strengthen fuzzing past outer framing CRCs
- **Locations:** `fuzz/fuzz_targets/read.rs`, `fuzz/fuzz_targets/validate.rs`
- **Problem:** Both fuzz targets feed raw bytes through multiple nested CRC32C envelopes, so mutations rarely survive framing to reach stream transforms, layouts, statistics verification, or writer lifecycle error states.
- **Suggested fix:** Add a structure-aware fuzz target that repairs prologue/frame/stream CRCs (or uses `arbitrary`) to directly fuzz `transform`, `decode`, `statistics`, and `Writer` lifecycle sequences (`append`, `flush`, `sync`, `finish`, including fixed-transform failures and poisoning).

---

## 5. Documentation Hygiene

### 5.1 P3 — Contradictory and stale documentation statements
- `README.md:483`: Says `"Recovery remains deferred."` immediately above the `"Explicit recovery"` section (`README.md:525`). Remove the stale sentence.
- `README.md:582`: Claims `"Zstandard is the crate's only dependency"`—update to reflect unconditional `crc32c` alongside optional `zstd`.
- `rust/error.rs:71-75`: Update doc comments on `ErrorKind::Poisoned` (to include encoding/publication failures, not just partial I/O failures) and `ErrorKind::FileReplaced` (to mention snapshot reads `read_block` / `scan` in addition to `refresh`).
- `roadmap.md`: Refresh completed stage headers (e.g., `"Stage 2 — in progress"` vs. current implementation state) and link to `audits/rc2/AUDIT.md` and `audits/rc3/AUDIT.md` if desired.
