//! Regression coverage for the four RC2 audit findings.
use acta::*;
use std::{path::Path, sync::Arc};
mod common;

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

#[test]
fn snapshot_rejects_atomic_replacement() {
    let dir = std::env::temp_dir().join(format!("acta-audit-replace-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let p = dir.join("original.acta");
    let q = dir.join("replacement.acta");
    write(&p, &[&[11]]);
    write(&q, &[&[99]]);
    let mut r = Reader::open(&p).unwrap();
    std::fs::rename(&q, &p).unwrap();
    assert_eq!(r.read_block(0).unwrap_err().kind(), ErrorKind::FileReplaced);
    assert_eq!(
        r.scan().next().unwrap().unwrap_err().kind(),
        ErrorKind::FileReplaced
    );
    assert_eq!(r.refresh().unwrap_err().kind(), ErrorKind::FileReplaced);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn an_open_scan_keeps_reading_its_original_handle_after_replacement() {
    let dir = std::env::temp_dir().join(format!("acta-fixed-scan-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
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
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn refresh_rejects_rewritten_prefix_with_identical_last_block() {
    for growth in [false, true] {
        let dir =
            std::env::temp_dir().join(format!("acta-fixed-prefix-{}-{growth}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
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
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn no_growth_refresh_checks_schema_even_when_data_frames_match() {
    let dir = std::env::temp_dir().join(format!("acta-fixed-schema-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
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
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn encoding_failure_poisoning_preserves_committed_prefix() {
    let p = std::env::temp_dir().join(format!("acta-audit-poison-{}.acta", std::process::id()));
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
    std::fs::remove_file(p).unwrap();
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
