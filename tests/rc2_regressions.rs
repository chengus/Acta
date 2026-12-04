//! Regression coverage for RC2 audit findings and follow-up fixes.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use acta::*;

mod common;

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let dir = std::env::temp_dir().join(format!(
            "acta-rc2-{label}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn join(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Replace `target` with `replacement` while keeping the original file linked
/// under `backup` so the filesystem cannot immediately recycle its identity.
fn replace_distinct(target: &Path, replacement: &Path, backup: &Path) {
    std::fs::rename(target, backup).unwrap();
    std::fs::rename(replacement, target).unwrap();
}

fn schema() -> Schema {
    Schema::new(
        1,
        vec![Column::new(1, "value", LogicalType::Int64, false)],
        None,
    )
}

fn batch(s: &Schema, values: &[i64]) -> RecordBatch {
    RecordBatch::try_new(
        Arc::new(s.clone()),
        vec![Array::Int64(PrimitiveArray::new(values.to_vec(), None))],
        values.len(),
    )
    .unwrap()
}

fn write(path: &Path, blocks: &[&[i64]]) {
    let s = schema();
    let mut w = Writer::create(path, s.clone(), WriterOptions::default()).unwrap();
    for values in blocks {
        w.append(batch(&s, values)).unwrap();
        w.flush().unwrap();
    }
    let _ = w.finish().unwrap();
}

fn time_schema() -> Schema {
    Schema::new(
        2,
        vec![
            Column::new(
                1,
                "ts",
                LogicalType::Timestamp {
                    unit: TimeUnit::Microsecond,
                    timezone: TimeZone::Utc,
                },
                false,
            ),
            Column::new(2, "value", LogicalType::Int64, false),
        ],
        Some(1),
    )
}

fn write_time(path: &Path, rows: &[(i64, i64)]) {
    let s = time_schema();
    let mut w = Writer::create(path, s.clone(), WriterOptions::default()).unwrap();
    let ts: Vec<i64> = rows.iter().map(|(t, _)| *t).collect();
    let vals: Vec<i64> = rows.iter().map(|(_, v)| *v).collect();
    let b = RecordBatch::try_new(
        Arc::new(s),
        vec![
            Array::Timestamp(TimestampArray::new(
                ts,
                None,
                TimeUnit::Microsecond,
                TimeZone::Utc,
            )),
            Array::Int64(PrimitiveArray::new(vals, None)),
        ],
        rows.len(),
    )
    .unwrap();
    w.append(b).unwrap();
    let _ = w.finish().unwrap();
}

#[test]
fn snapshot_rejects_atomic_replacement() {
    let dir = TempDir::new("replace");
    let p = dir.join("original.acta");
    let q = dir.join("replacement.acta");
    let backup = dir.join("original-identity.acta");
    write(&p, &[&[11]]);
    write(&q, &[&[99]]);
    let mut r = Reader::open(&p).unwrap();
    replace_distinct(&p, &q, &backup);
    assert_eq!(r.read_block(0).unwrap_err().kind(), ErrorKind::FileReplaced);
    assert_eq!(
        r.scan().next().unwrap().unwrap_err().kind(),
        ErrorKind::FileReplaced
    );
    assert_eq!(r.refresh().unwrap_err().kind(), ErrorKind::FileReplaced);
}

/// Replacing a path while a scan holds an open handle relies on POSIX rename
/// semantics; Windows forbids renaming over an open file handle.
#[cfg(unix)]
#[test]
fn an_open_scan_keeps_reading_its_original_handle_after_replacement() {
    let dir = TempDir::new("open-scan");
    let p = dir.join("original.acta");
    let q = dir.join("replacement.acta");
    write(&p, &[&[11], &[12]]);
    write(&q, &[&[99], &[100]]);
    let reader = Reader::open(&p).unwrap();
    let mut scan = reader.scan();
    assert_eq!(
        scan.next().unwrap().unwrap().column(0).unwrap().value_at(0),
        Some(ScalarValue::Int64(11))
    );
    std::fs::rename(&q, &p).unwrap();
    assert_eq!(
        scan.next().unwrap().unwrap().column(0).unwrap().value_at(0),
        Some(ScalarValue::Int64(12))
    );
    assert!(scan.next().is_none());
    drop(scan);
    assert_eq!(
        reader.scan().next().unwrap().unwrap_err().kind(),
        ErrorKind::FileReplaced
    );
}

#[test]
fn fully_pruned_scan_rejects_atomic_replacement_and_fuses() {
    let dir = TempDir::new("pruned-replace");
    let p = dir.join("original.acta");
    let q = dir.join("replacement.acta");
    let backup = dir.join("original-identity.acta");
    write_time(&p, &[(100, 11)]);
    write_time(&q, &[(500, 99)]);

    let reader = Reader::open(&p).unwrap();
    replace_distinct(&p, &q, &backup);

    // Every block in the snapshot is pruned by `[500, 600)`, yet the scan must
    // still refuse the replaced path rather than silently yielding empty.
    let mut scan = reader
        .scan()
        .primary_range(PrimaryRange::timestamp(500, 600))
        .unwrap();
    assert_eq!(scan.remaining_candidate_blocks(), 0);
    assert_eq!(scan.size_hint(), (0, Some(1)));
    assert_eq!(
        scan.next().unwrap().unwrap_err().kind(),
        ErrorKind::FileReplaced
    );
    assert!(scan.next().is_none(), "fused after reporting replacement");
    assert_eq!(scan.size_hint(), (0, Some(0)));
}

#[test]
fn refresh_rejects_rewritten_prefix_with_identical_last_block() {
    for growth in [false, true] {
        let dir = TempDir::new(&format!("prefix-{growth}"));
        let p = dir.join("original.acta");
        let q = dir.join("replacement.acta");
        write(&p, &[&[11], &[22]]);
        let blocks: &[&[i64]] = if growth {
            &[&[99], &[22], &[33]]
        } else {
            &[&[99], &[22]]
        };
        write(&q, blocks);
        let mut r = Reader::open(&p).unwrap();
        let before = r.clone();
        std::fs::write(&p, std::fs::read(&q).unwrap()).unwrap();
        assert_eq!(r.refresh().unwrap_err().kind(), ErrorKind::FileReplaced);
        assert_eq!(r, before, "failed refresh must be transactional");
        assert_eq!(r.read_block(0).unwrap_err().kind(), ErrorKind::FileReplaced);
    }
}

#[test]
fn in_place_schema_rewrite_is_rejected_by_refresh_read_block_and_scan() {
    let dir = TempDir::new("schema-rewrite");
    let p = dir.join("original.acta");
    let q = dir.join("replacement.acta");
    write(&p, &[&[11]]);
    let different = Schema::new(
        1,
        vec![Column::new(1, "other", LogicalType::Int64, false)],
        None,
    );
    let mut writer = Writer::create(&q, different.clone(), WriterOptions::default()).unwrap();
    writer.append(batch(&different, &[11])).unwrap();
    let _ = writer.finish().unwrap();
    let mut reader = Reader::open(&p).unwrap();
    let before = reader.clone();
    assert_eq!(
        std::fs::metadata(&p).unwrap().len(),
        std::fs::metadata(&q).unwrap().len()
    );
    std::fs::write(&p, std::fs::read(&q).unwrap()).unwrap();

    assert_eq!(
        reader.refresh().unwrap_err().kind(),
        ErrorKind::FileReplaced
    );
    assert_eq!(reader, before);
    assert_eq!(
        reader.read_block(0).unwrap_err().kind(),
        ErrorKind::FileReplaced
    );
    assert_eq!(
        reader.scan().next().unwrap().unwrap_err().kind(),
        ErrorKind::FileReplaced
    );
}

#[test]
fn corrupted_final_trailer_reports_corruption_rather_than_file_replaced() {
    // Multi-block file: flipping a bit in the final data frame's commit trailer
    // must surface as Corruption, not FileReplaced.
    let dir = TempDir::new("corrupt-trailer");
    let p = dir.join("data.acta");
    write(&p, &[&[11], &[22]]);
    let mut reader = Reader::open(&p).unwrap();
    let before = reader.clone();
    let mut bytes = std::fs::read(&p).unwrap();
    let last = bytes.len() - 1;
    bytes[last] ^= 0x01;
    std::fs::write(&p, &bytes).unwrap();
    assert_eq!(reader.refresh().unwrap_err().kind(), ErrorKind::Corruption);
    assert_eq!(reader, before);

    // Schema-only file: flipping a bit in the schema frame's commit trailer
    // must likewise report Corruption.
    let q = dir.join("schema-only.acta");
    let s = schema();
    let _ = Writer::create(&q, s, WriterOptions::default())
        .unwrap()
        .finish()
        .unwrap();
    let mut empty_reader = Reader::open(&q).unwrap();
    let mut schema_bytes = std::fs::read(&q).unwrap();
    let schema_last = schema_bytes.len() - 1;
    schema_bytes[schema_last] ^= 0x01;
    std::fs::write(&q, &schema_bytes).unwrap();
    assert_eq!(
        empty_reader.refresh().unwrap_err().kind(),
        ErrorKind::Corruption
    );
}

#[test]
fn refresh_reports_file_replaced_when_rewritten_frame_exceeds_old_extent() {
    let dir = TempDir::new("longer-rewrite");
    let p = dir.join("original.acta");
    let q = dir.join("longer.acta");
    write(&p, &[&[11]]);
    let mut reader = Reader::open(&p).unwrap();
    let before = reader.clone();

    // Rewrite block 0 in place with a valid larger frame so its total length
    // exceeds the snapshot's original `file_size`, while growing the file.
    write(&q, &[&[11, 22, 33, 44, 55, 66, 77, 88, 99, 100]]);
    let longer = std::fs::read(&q).unwrap();
    assert!(longer.len() as u64 > reader.file_metadata().file_size());
    std::fs::write(&p, &longer).unwrap();

    assert_eq!(
        reader.refresh().unwrap_err().kind(),
        ErrorKind::FileReplaced
    );
    assert_eq!(reader, before);
    assert_eq!(
        reader.read_block(0).unwrap_err().kind(),
        ErrorKind::FileReplaced
    );
}

#[test]
fn encoding_failure_poisoning_preserves_committed_prefix() {
    let dir = TempDir::new("poison");
    let p = dir.join("poison.acta");
    let s = schema();
    let mut w = Writer::create(
        &p,
        s.clone(),
        WriterOptions::default()
            .with_encoding(WriterEncoding::Fixed(WriterTransform::DeltaOfDelta)),
    )
    .unwrap();
    w.append(batch(&s, &[1, 2])).unwrap();
    w.flush().unwrap();
    w.append(batch(&s, &[7])).unwrap();
    assert_eq!(w.flush().unwrap_err().kind(), ErrorKind::InvalidArgument);
    let accounting = w.accounting();
    assert_eq!(
        w.append(batch(&s, &[8])).unwrap_err().kind(),
        ErrorKind::Poisoned
    );
    assert_eq!(w.flush().unwrap_err().kind(), ErrorKind::Poisoned);
    assert_eq!(w.sync().unwrap_err().kind(), ErrorKind::Poisoned);
    assert_eq!(w.accounting(), accounting);
    assert_eq!(w.finish().unwrap_err().kind(), ErrorKind::Poisoned);
    assert_eq!(Reader::open(&p).unwrap().total_rows(), 2);
}

#[test]
fn frame_of_reference_rejects_base_that_is_not_minimum() {
    let mut payload = 0_i64.to_le_bytes().to_vec();
    payload.extend_from_slice(&[1, 1]); // width 1, one offset = 1; actual minimum is 1, base is 0
    let bytes = common::column_file(
        1,
        &common::TestColumn::new(
            common::int64_column(1, "value"),
            common::LAYOUT_PLAIN,
            vec![common::TestStream::new(
                common::STREAM_VALUES,
                common::TRANSFORM_FRAME_OF_REFERENCE,
                1,
                payload,
            )],
        ),
    );
    let file = common::TemporaryFile::new("audit-for-minimum", &bytes);
    assert_eq!(
        Reader::open(file.path())
            .unwrap()
            .read_block(0)
            .unwrap_err()
            .kind(),
        ErrorKind::Corruption
    );
    assert_eq!(
        validate_with_options(
            file.path(),
            ValidationOptions::default().with_level(ValidationLevel::Full)
        )
        .unwrap_err()
        .kind(),
        ErrorKind::Corruption
    );
}
