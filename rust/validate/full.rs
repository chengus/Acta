//! Full validation over one captured reader snapshot.

use std::path::Path;

use crate::error::Result;
use crate::read::Reader;

use super::report::ValidationReport;

/// Decode every complete block in the snapshot discovered by `Reader::open`.
///
/// # Snapshot
///
/// `Reader::open` captures the file extent before it walks the file and
/// retains the complete block list, and every read this pass makes is bounded
/// by that extent. A concurrent append therefore cannot enter this pass: bytes
/// written after the extent was measured are outside every read.
///
/// The scan checks the identity of the handle it opens against discovery and
/// checks every frame against its discovered fingerprint. A replaced path or
/// changed valid frame is refused instead of adopting new bytes under old
/// metadata. These are point-in-time checks, not a lock against concurrent
/// rewriting of committed bytes.
///
/// # Frame count
///
/// The report's frame count comes from the shared structural walk by way of
/// the reader snapshot, not from the block count. Deriving it here would
/// silently disagree with structural validation the moment a frame type that
/// is not a data frame becomes legal.
pub(crate) fn validate_path(
    path: &Path,
    limits: crate::limits::Limits,
) -> Result<ValidationReport> {
    let reader = Reader::open_with_limits(path, limits)?;
    for block in reader.scan() {
        block?;
    }

    let metadata = reader.file_metadata();
    Ok(ValidationReport::from_snapshot(
        metadata.format_version(),
        metadata.feature_flags(),
        metadata.frame_count(),
        metadata.file_size(),
        metadata.last_good_offset(),
        metadata.incomplete_tail(),
    ))
}
