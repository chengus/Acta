//! Synchronous discovery of a stable metadata snapshot.

use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::error::{Error, ErrorContext, Result};
use crate::format::constants::TRAILER_SIZE;
use crate::format::data_frame;
use crate::format::frame::{self, FrameRead};
use crate::format::scan::{FileScan, ResumePoint};
use crate::limits::Limits;
use crate::schema::Schema;

use super::block::{BlockMetadata, PrimaryBounds};
use super::budget::ScanBudget;
use super::decode;
use super::identity::{self, FileIdentity};
use super::scan::Scan;
use super::tail::Tail;

/// The width of the opaque file ID a v0.2 prologue carries.
pub const FILE_ID_SIZE: usize = 16;

/// File-level metadata retained by a [`Reader`] snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileMetadata {
    format_version: (u16, u16),
    feature_flags: u64,
    file_id: [u8; FILE_ID_SIZE],
    schema_id: u64,
    file_size: u64,
    last_good_offset: u64,
    /// Complete frames in the snapshot, counting the schema frame. Carried
    /// from the shared walk rather than recomputed, so full validation and
    /// structural validation cannot drift apart if a future frame type stops
    /// contributing exactly one data block per frame.
    frame_count: u64,
    block_count: u64,
    total_rows: u64,
    incomplete_tail: bool,
    /// The sequence number the next appended data frame must carry.
    ///
    /// Carried from the walk rather than derived from `frame_count`. The two
    /// agree only while every frame after the schema frame is a data frame,
    /// and section 14 reserves checkpoint frames, which would occupy a
    /// sequence number without contributing a data block. A refresh that
    /// continued from a count would then expect the wrong sequence.
    next_sequence: u64,
    /// The base row ID the next appended data block must carry, when the file
    /// enables implicit row IDs. Also carried from the walk rather than
    /// re-derived from `total_rows`.
    next_row_id: Option<u64>,
    /// The commit trailer of the last frame this snapshot committed, exactly
    /// as it was stored when the snapshot committed it.
    ///
    /// This is how a refresh knows the committed bytes under it are still its
    /// own. See [`Reader::expect_own_committed_bytes`].
    commit_anchor: [u8; TRAILER_SIZE],
    /// In-memory change detector for the schema frame, captured at open time.
    schema_fingerprint: u64,
    /// Byte immediately following the schema frame.
    first_data_frame_offset: u64,
}

impl FileMetadata {
    /// The format version declared by the file prologue.
    pub fn format_version(&self) -> (u16, u16) {
        self.format_version
    }

    /// The prologue feature flags.
    pub fn feature_flags(&self) -> u64 {
        self.feature_flags
    }

    /// The opaque file ID from the prologue. It is identity metadata, not a
    /// content hash.
    pub fn file_id(&self) -> &[u8; FILE_ID_SIZE] {
        &self.file_id
    }

    /// The schema ID shared by the schema and data frames.
    pub fn schema_id(&self) -> u64 {
        self.schema_id
    }

    /// The file length observed when the reader opened it.
    pub fn file_size(&self) -> u64 {
        self.file_size
    }

    /// The byte after the last complete committed frame.
    pub fn last_good_offset(&self) -> u64 {
        self.last_good_offset
    }

    /// The number of complete data blocks in this snapshot.
    pub fn block_count(&self) -> u64 {
        self.block_count
    }

    /// Complete frames in this snapshot, counting the schema frame.
    ///
    /// Internal: this exists so full validation can report the same frame
    /// count the structural walk produced instead of deriving one from the
    /// block count.
    pub(crate) fn frame_count(&self) -> u64 {
        self.frame_count
    }

    /// The checked sum of the row counts of all complete data blocks.
    pub fn total_rows(&self) -> u64 {
        self.total_rows
    }

    /// Whether a final append ended before its next frame was committed.
    ///
    /// False means the snapshot ends exactly after its last committed frame.
    pub fn incomplete_tail(&self) -> bool {
        self.incomplete_tail
    }
}

/// A metadata-first, open-time snapshot of an Acta v0.2 file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reader {
    path: PathBuf,
    limits: Limits,
    schema: Arc<Schema>,
    file_metadata: FileMetadata,
    blocks: Vec<BlockMetadata>,
    identity: FileIdentity,
}

/// What one [`Reader::refresh`] added to a snapshot.
///
/// The counts describe only the frames discovered by that call, never the
/// frames the snapshot already held, so the sum of a report's
/// [`blocks_added`](Self::blocks_added) across refreshes is the total number
/// of blocks the refresh path has contributed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct RefreshReport {
    blocks_added: u64,
    rows_added: u64,
    previous_file_size: u64,
    observed_file_size: u64,
    incomplete_tail: bool,
    /// Bytes of committed prefix validation and newly discovered frames.
    /// A [`Tail`] folds this into its discovery and decoding metrics.
    frame_bytes_scanned: u64,
}

impl RefreshReport {
    /// Complete data frames discovered and added by this refresh.
    pub fn blocks_added(&self) -> u64 {
        self.blocks_added
    }

    /// The checked sum of the row counts of the added blocks.
    pub fn rows_added(&self) -> u64 {
        self.rows_added
    }

    /// The file extent this snapshot held before the refresh.
    pub fn previous_file_size(&self) -> u64 {
        self.previous_file_size
    }

    /// The file extent the refresh observed.
    pub fn observed_file_size(&self) -> u64 {
        self.observed_file_size
    }

    /// Whether the refresh left a physically incomplete frame after the last
    /// complete committed frame.
    ///
    /// True here does not mean the snapshot is damaged: an interrupted append
    /// exposes no block and a later refresh may see that tail become a
    /// complete committed frame.
    pub fn incomplete_tail(&self) -> bool {
        self.incomplete_tail
    }

    /// Bytes of committed prefix validation and newly discovered frames.
    ///
    /// Internal: a [`Tail`] folds this into its own metrics so the byte count
    /// it reports covers discovery as well as decoding.
    pub(crate) fn frame_bytes_scanned(&self) -> u64 {
        self.frame_bytes_scanned
    }
}

impl Reader {
    /// Open a file and discover its complete committed schema and data frames.
    ///
    /// The file extent is captured before scanning, so later appends do not
    /// alter this reader; reopen the path to obtain a newer snapshot. A final
    /// frame the file ends inside is an interrupted append: it is excluded from
    /// the snapshot and reported by [`FileMetadata::incomplete_tail`]. A frame
    /// that is present in full but damaged is corruption and fails the open.
    ///
    /// Section 6.2 permits a metadata-only open to defer the frame body CRC.
    /// This reader deliberately does not: every committed frame is checksummed
    /// here, which costs one pass over the file and in exchange makes an
    /// interrupted append distinguishable from damage at open time rather than
    /// at first read.
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self> {
        Self::open_with_limits(path, Limits::default())
    }

    /// Open a file with explicit frame, metadata, and snapshot limits.
    pub fn open_with_limits<P: AsRef<Path>>(path: P, limits: Limits) -> Result<Self> {
        let path = path.as_ref().to_owned();
        let file = File::open(&path)
            .map_err(|error| Error::io(error, None).with_context(ErrorContext::File))?;
        let identity = FileIdentity::capture(&file)
            .map_err(|error| Error::io(error, None).with_context(ErrorContext::File))?;
        let mut scan = FileScan::from_file(file, limits)?;

        let mut blocks: Vec<BlockMetadata> = Vec::new();
        let mut total_rows = 0_u64;
        let walk = scan.walk_data_frames(|frame, block| {
            let offset = Some(frame.frame_offset);
            let block_count = u64::try_from(blocks.len()).map_err(|_| {
                Error::resource_limit("block count does not fit the configured limit", offset)
                    .with_context(ErrorContext::File)
            })?;
            if block_count >= limits.max_blocks() {
                return Err(Error::resource_limit(
                    format!(
                        "data block count exceeds the {}-block limit",
                        limits.max_blocks()
                    ),
                    offset,
                )
                .with_context(ErrorContext::File));
            }
            blocks.try_reserve(1).map_err(|_| {
                Error::resource_limit("unable to reserve block metadata", offset)
                    .with_context(ErrorContext::File)
            })?;
            total_rows = total_rows.checked_add(block.row_count).ok_or_else(|| {
                Error::corruption("total row count overflow", offset)
                    .with_context(ErrorContext::File)
            })?;
            blocks.push(
                BlockMetadata::new(
                    frame.sequence,
                    frame.frame_offset,
                    frame.total_length,
                    block.row_count,
                    block.base_row_id,
                    block
                        .primary_bounds
                        .map(|(minimum, maximum)| PrimaryBounds::new(minimum, maximum)),
                    block.ts_sorted,
                )
                .with_fingerprint(frame.fingerprint),
            );
            Ok(())
        })?;

        let prologue = scan.prologue();
        let block_count = u64::try_from(blocks.len()).map_err(|_| {
            Error::resource_limit("block count does not fit the configured limit", None)
                .with_context(ErrorContext::File)
        })?;
        let file_size = scan.file_size();
        let schema = Arc::new(scan.schema().clone());
        let schema_id = schema.schema_id();
        let schema_fingerprint = scan.schema_fingerprint();
        let first_data_frame_offset = scan.first_data_frame_offset();
        // The schema frame is always complete by the time the walk runs, so a
        // committed boundary always follows at least one frame and there is
        // always an anchor to capture, even for a file with no data blocks.
        let commit_anchor =
            frame::read_commit_trailer(&mut scan.into_file(), file_size, walk.last_good_offset)?;
        let file_metadata = FileMetadata {
            format_version: prologue.format_version,
            feature_flags: prologue.feature_flags,
            file_id: prologue.file_id,
            schema_id,
            file_size,
            last_good_offset: walk.last_good_offset,
            frame_count: walk.frame_count,
            block_count,
            total_rows,
            incomplete_tail: walk.incomplete_tail,
            next_sequence: walk.next_sequence,
            next_row_id: walk.next_row_id,
            commit_anchor,
            schema_fingerprint,
            first_data_frame_offset,
        };

        Ok(Self {
            path,
            limits,
            schema,
            file_metadata,
            blocks,
            identity,
        })
    }

    /// Extend this snapshot with frames committed since it was opened or last
    /// refreshed.
    ///
    /// Refresh starts at this reader's own committed boundary — its last good
    /// offset, expected next sequence, and expected next implicit row ID — and
    /// validates every frame it discovers beyond that boundary exactly as
    /// [`Self::open`] validates a whole file: prefix and prefix CRC, bounded
    /// lengths and checked arithmetic, header, payload, trailer, and body CRC,
    /// frame type and sequence, schema ID, block metadata, implicit row-ID
    /// continuity, and the configured resource limits. Newly discovered blocks
    /// are appended to the snapshot in exact file/sequence order.
    ///
    /// The snapshot is mutated only after the discovery pass succeeds, so a
    /// failed refresh leaves every field and block vector unchanged. A refresh
    /// that finds no growth succeeds with zero additions; one that finds only
    /// an incomplete next frame succeeds with zero additions and reports
    /// `incomplete_tail`. Repeated refreshes never add the same frame twice,
    /// and a no-growth refresh leaves the reported file size unchanged.
    ///
    /// A physically incomplete tail is an interrupted append, not corruption,
    /// and may become a complete committed frame by the next refresh. A later
    /// refresh also accepts a safe Stage 8b repair that shrank only that
    /// uncommitted tail back to the previous `last_good_offset`, and it clears
    /// the tail. A file that shrank below the committed boundary is refused
    /// with [`ErrorKind::FileTruncated`](crate::ErrorKind::FileTruncated).
    ///
    /// # Refusing another file at the same path
    ///
    /// The file-system identity is compared on the handle used for discovery,
    /// so an atomically replaced path returns
    /// [`ErrorKind::FileReplaced`](crate::ErrorKind::FileReplaced).
    /// To detect in-place rewrites, every previously committed data frame is
    /// checksummed again and compared with its open-time fingerprint. The
    /// prologue and schema are also checked, including on no-growth refreshes.
    /// A changed valid frame returns `FileReplaced`; damaged framing keeps its
    /// normal corruption error. Failed refreshes leave the snapshot unchanged.
    ///
    /// This requires a pass over the committed prefix on every refresh, even
    /// when no data was appended. Fingerprints are in-memory change detectors,
    /// not authentication against deliberately constructed hash collisions.
    /// Concurrent append is supported; concurrent rewriting of committed bytes
    /// is not an atomic operation with respect to these point-in-time checks.
    ///
    /// Refresh never truncates, repairs, or acquires the writer lock.
    ///
    /// ```no_run
    /// # use acta::Reader;
    /// let mut reader = Reader::open("data.acta")?;
    /// let report = reader.refresh()?;
    /// println!("{} new block(s)", report.blocks_added());
    /// # Ok::<(), acta::Error>(())
    /// ```
    pub fn refresh(&mut self) -> Result<RefreshReport> {
        let previous_file_size = self.file_metadata.file_size;
        let boundary = self.file_metadata.last_good_offset;
        let (file, observed_size) = self.open_verified_handle()?;
        if observed_size < boundary {
            return Err(Error::file_truncated(
                format!(
                    "the file is {observed_size} bytes, below the committed boundary {boundary}"
                ),
                Some(observed_size),
            )
            .with_context(ErrorContext::File));
        }

        // Validate the prologue and schema frame against the single captured
        // extent, then revalidate every committed data frame before comparing
        // the final commit anchor so malformed frames report corruption rather
        // than file replacement.
        let mut scan = FileScan::from_file_with_size(file, observed_size, self.limits)?;
        self.expect_own_file_header(&scan)?;
        for index in 0..self.blocks.len() {
            self.frame_at_extent(scan.file_mut(), observed_size, index)?;
        }
        self.expect_own_committed_bytes(scan.file_mut(), observed_size)?;
        let prefix_bytes_scanned = boundary;

        if observed_size == boundary {
            // No growth, or a Stage 8b repair has already removed the
            // uncommitted tail back to this boundary. Either way the file ends
            // exactly at the last complete frame, whose entire prefix the
            // checks above confirmed is still this snapshot's own, so the
            // snapshot needs only its extent and tail state corrected; the
            // committed counts are already what a walk would report.
            self.file_metadata.file_size = observed_size;
            self.file_metadata.incomplete_tail = false;
            return Ok(RefreshReport {
                blocks_added: 0,
                rows_added: 0,
                previous_file_size,
                observed_file_size: observed_size,
                incomplete_tail: false,
                frame_bytes_scanned: prefix_bytes_scanned,
            });
        }

        // A successful discovery pass stages new blocks here and only commits
        // them, together with the updated file metadata, once the whole walk
        // has validated. A failure anywhere leaves this reader untouched.
        let mut staged: Vec<BlockMetadata> = Vec::new();
        let mut total_rows = self.file_metadata.total_rows;
        // The handle the checks above used is the handle discovery reads, so
        // there is no second open and no window between the two.
        let walk = scan.walk_data_frames_from(self.resume_point(), |frame, block| {
            let offset = Some(frame.frame_offset);
            let staged_count = u64::try_from(staged.len()).map_err(|_| {
                Error::resource_limit("block count does not fit the configured limit", offset)
                    .with_context(ErrorContext::File)
            })?;
            let total_count = self
                .file_metadata
                .block_count
                .checked_add(staged_count)
                .ok_or_else(|| {
                    Error::corruption("block count overflow", offset)
                        .with_context(ErrorContext::File)
                })?;
            if total_count >= self.limits.max_blocks() {
                return Err(Error::resource_limit(
                    format!(
                        "data block count exceeds the {}-block limit",
                        self.limits.max_blocks()
                    ),
                    offset,
                )
                .with_context(ErrorContext::File));
            }
            staged.try_reserve(1).map_err(|_| {
                Error::resource_limit("unable to reserve block metadata", offset)
                    .with_context(ErrorContext::File)
            })?;
            total_rows = total_rows.checked_add(block.row_count).ok_or_else(|| {
                Error::corruption("total row count overflow", offset)
                    .with_context(ErrorContext::File)
            })?;
            staged.push(
                BlockMetadata::new(
                    frame.sequence,
                    frame.frame_offset,
                    frame.total_length,
                    block.row_count,
                    block.base_row_id,
                    block
                        .primary_bounds
                        .map(|(minimum, maximum)| PrimaryBounds::new(minimum, maximum)),
                    block.ts_sorted,
                )
                .with_fingerprint(frame.fingerprint),
            );
            Ok(())
        })?;

        let blocks_added = u64::try_from(staged.len()).map_err(|_| {
            Error::resource_limit("block count does not fit the configured limit", None)
                .with_context(ErrorContext::File)
        })?;
        let rows_added = total_rows - self.file_metadata.total_rows;
        let block_count = self
            .file_metadata
            .block_count
            .checked_add(blocks_added)
            .ok_or_else(|| {
                Error::corruption("block count overflow", Some(walk.last_good_offset))
                    .with_context(ErrorContext::File)
            })?;
        // The walk bounded itself by the extent this scan captured, so the
        // snapshot records that extent rather than the one stat'd before it:
        // a file that grew between the two is described by what was read.
        let file_size = scan.file_size();
        let prologue = scan.prologue();
        let schema_id = scan.schema().schema_id();
        let schema_fingerprint = scan.schema_fingerprint();
        let first_data_frame_offset = scan.first_data_frame_offset();
        let commit_anchor =
            frame::read_commit_trailer(&mut scan.into_file(), file_size, walk.last_good_offset)?;
        let file_metadata = FileMetadata {
            format_version: prologue.format_version,
            feature_flags: prologue.feature_flags,
            file_id: prologue.file_id,
            schema_id,
            file_size,
            last_good_offset: walk.last_good_offset,
            frame_count: walk.frame_count,
            block_count,
            total_rows,
            incomplete_tail: walk.incomplete_tail,
            next_sequence: walk.next_sequence,
            next_row_id: walk.next_row_id,
            commit_anchor,
            schema_fingerprint,
            first_data_frame_offset,
        };

        // Everything that can fail has failed by now, so the snapshot changes
        // in one step: a caller never observes extended blocks described by
        // metadata that predates them.
        self.blocks.extend(staged);
        self.file_metadata = file_metadata;

        Ok(RefreshReport {
            blocks_added,
            rows_added,
            previous_file_size,
            observed_file_size: file_size,
            incomplete_tail: walk.incomplete_tail,
            frame_bytes_scanned: prefix_bytes_scanned + walk.frame_bytes_scanned,
        })
    }

    /// Confirm the final commit trailer matches the snapshot's boundary after
    /// the committed prefix frames have been validated.
    fn expect_own_committed_bytes(&self, file: &mut File, file_size: u64) -> Result<()> {
        let anchor =
            frame::read_commit_trailer(file, file_size, self.file_metadata.last_good_offset)?;
        if anchor != self.file_metadata.commit_anchor {
            return Err(identity::replaced(&self.path));
        }
        Ok(())
    }

    /// Check the file header even when the file has not grown. Schema IDs alone
    /// cannot distinguish two schemas with different column meanings.
    fn expect_own_file_header(&self, scan: &FileScan) -> Result<()> {
        let prologue = scan.prologue();
        let matches = prologue.format_version == self.file_metadata.format_version
            && prologue.feature_flags == self.file_metadata.feature_flags
            && prologue.file_id == self.file_metadata.file_id
            && scan.first_data_frame_offset() == self.file_metadata.first_data_frame_offset
            && scan.schema_fingerprint() == self.file_metadata.schema_fingerprint
            && scan.schema() == &*self.schema;
        if !matches {
            return Err(identity::replaced(&self.path));
        }
        Ok(())
    }

    /// Start a live tail over this reader.
    ///
    /// The tail begins after the blocks this snapshot already holds and polls
    /// the path for newly committed frames, revalidating the committed prefix
    /// on each refresh. Existing blocks remain available through
    /// [`Self::scan`].
    ///
    /// A poll returns `None` when nothing is committed yet, which is never the
    /// end of the stream, so a tail is followed until the caller decides to
    /// stop rather than until it runs out — that is why this loop is not a
    /// `while let`.
    ///
    /// ```no_run
    /// # use acta::Reader;
    /// # fn keep_following() -> bool { true }
    /// # fn wait_a_while() {}
    /// let mut reader = Reader::open("data.acta")?;
    /// let mut tail = reader.tail().project(["value"])?;
    /// while keep_following() {
    ///     match tail.poll_next()? {
    ///         // one newly committed matching block per poll
    ///         Some(batch) => println!("{} new row(s)", batch.row_count()),
    ///         // nothing committed yet; the caller chooses how long to wait
    ///         None => wait_a_while(),
    ///     }
    /// }
    /// # Ok::<(), acta::Error>(())
    /// ```
    pub fn tail(&mut self) -> Tail<'_> {
        Tail::new(self)
    }

    /// The immutable schema reconstructed from the schema frame.
    pub fn schema(&self) -> &Schema {
        &self.schema
    }

    /// File-level metadata captured at open time.
    pub fn file_metadata(&self) -> &FileMetadata {
        &self.file_metadata
    }

    /// Complete data blocks in file/sequence order.
    pub fn blocks(&self) -> &[BlockMetadata] {
        &self.blocks
    }

    /// The checked sum of rows in all complete blocks.
    pub fn total_rows(&self) -> u64 {
        self.file_metadata.total_rows()
    }

    /// The shared schema handle, so a scan can hand the same allocation to
    /// every block decode instead of cloning the schema per block.
    pub(crate) fn schema_handle(&self) -> &Arc<Schema> {
        &self.schema
    }

    pub(crate) fn limits(&self) -> Limits {
        self.limits
    }

    /// The continuation state a refresh resumes from: this snapshot's last
    /// committed byte offset, the sequence number the next data frame must
    /// carry, the next implicit base row ID when the file enables them, and
    /// the frame count reached so far.
    ///
    /// Every field is carried forward from the walk that produced this
    /// snapshot rather than re-derived from the counters beside it. The two
    /// would agree today, but only because every frame after the schema frame
    /// is a data frame; section 14 reserves checkpoint frames, which would
    /// take a sequence number without contributing a block or a row.
    pub(crate) fn resume_point(&self) -> ResumePoint {
        ResumePoint {
            offset: self.file_metadata.last_good_offset,
            sequence: self.file_metadata.next_sequence,
            expected_base_row_id: self.file_metadata.next_row_id,
            frame_count: self.file_metadata.frame_count,
        }
    }

    /// Lazily decode the complete blocks in this snapshot in file order.
    ///
    /// The iterator reads one block only when its item is requested and
    /// yields [`Result<crate::RecordBatch>`] so decode and I/O failures are
    /// reported during iteration. The scan is isolated from later appends:
    /// it uses the file extent and committed block list captured by this
    /// reader when it was opened.
    ///
    /// By default every column is returned in schema order.
    /// [`Scan::project`] restricts and reorders the columns, and
    /// [`Scan::primary_range`] restricts the rows, pruning whole blocks by
    /// their stored bounds before reading them. Both are configured against
    /// the captured schema and fail immediately rather than during iteration.
    pub fn scan(&self) -> Scan<'_> {
        Scan::new(self)
    }

    /// Decode one complete data block in schema column order.
    ///
    /// The index is the zero-based position returned by [`Self::blocks`],
    /// which is also file and sequence order; it is not the frame sequence
    /// number, which starts at one. An index past the last block is a caller
    /// mistake rather than a defect in the file, so it is reported as
    /// [`ErrorKind::InvalidArgument`](crate::ErrorKind::InvalidArgument).
    ///
    /// Decoding uses the file extent captured by [`Self::open`], so a later
    /// append cannot become part of this snapshot. A replaced file identity
    /// or changed valid frame returns [`crate::ErrorKind::FileReplaced`].
    pub fn read_block(&self, index: usize) -> Result<crate::RecordBatch> {
        let mut file = self.open_snapshot_file()?;
        self.decode_block_at(&mut file, index)
    }

    /// Open the snapshot path, verify file-system identity on that handle, and
    /// capture its current extent once.
    fn open_verified_handle(&self) -> Result<(File, u64)> {
        let file = File::open(&self.path)
            .map_err(|error| Error::io(error, None).with_context(ErrorContext::File))?;
        self.identity.expect_unchanged(&file, &self.path)?;
        let observed_size = file
            .metadata()
            .map(|metadata| metadata.len())
            .map_err(|error| Error::io(error, None).with_context(ErrorContext::File))?;
        Ok((file, observed_size))
    }

    /// Open and check identity, prologue, and schema on the handle that will
    /// actually be read.
    pub(crate) fn open_snapshot_file(&self) -> Result<File> {
        let (file, observed_size) = self.open_verified_handle()?;
        if observed_size < self.file_metadata.first_data_frame_offset {
            return Err(Error::file_truncated(
                format!(
                    "the file is {observed_size} bytes, below the schema frame boundary {}",
                    self.file_metadata.first_data_frame_offset
                ),
                Some(observed_size),
            )
            .with_context(ErrorContext::File));
        }
        let scan = FileScan::from_file_with_size(file, observed_size, self.limits)?;
        self.expect_own_file_header(&scan)?;
        Ok(scan.into_file())
    }

    /// Decode one complete data block using an already-open file handle.
    ///
    /// Shared by [`Self::read_block`], which opens the file per call, and
    /// [`Scan`], which opens it once and reuses the handle across the scan.
    fn decode_block_at(&self, file: &mut File, index: usize) -> Result<crate::RecordBatch> {
        let frame = self.frame_at(file, index)?;
        let layout = data_frame::read_layout(
            file,
            &frame,
            &self.schema,
            self.file_metadata.feature_flags,
            self.expected_base_row_id(index),
            self.limits,
        )?;
        decode::decode_block(
            file,
            self.file_metadata.file_size,
            &frame,
            &layout,
            Arc::clone(&self.schema),
            self.limits,
        )
    }

    /// Decode a selected set of columns from one complete data block. The
    /// scan module owns planning, pruning, and row filtering; this helper only
    /// performs the same frame/layout validation and physical stream decode as
    /// the full-column path, with a shared cumulative scan budget.
    pub(crate) fn decode_selected_block_at(
        &self,
        file: &mut File,
        index: usize,
        selection: &decode::Selection<'_>,
        scan_budget: &mut ScanBudget,
    ) -> Result<decode::DecodedBlock> {
        let frame = self.frame_at(file, index)?;
        // Reading the frame streamed its whole body to check the commit
        // trailer, and the layout read below re-reads the block header. Both
        // are bytes this scan spent on this block, whatever it goes on to
        // decode from it.
        scan_budget.record_bytes_read(frame.total_length)?;
        scan_budget.record_bytes_read(frame.header_length)?;

        let layout = data_frame::read_selected_layout(
            file,
            &frame,
            &self.schema,
            self.file_metadata.feature_flags,
            self.expected_base_row_id(index),
            self.limits,
            &self.selected_column_ids(selection)?,
        )?;
        decode::decode_selected_block(
            file,
            self.file_metadata.file_size,
            &frame,
            &layout,
            selection,
            Some(scan_budget),
            self.limits,
        )
    }

    /// The column IDs a selection reads, in no particular order.
    fn selected_column_ids(&self, selection: &decode::Selection<'_>) -> Result<Vec<u32>> {
        let mut ids = Vec::new();
        ids.try_reserve(selection.selected.len().saturating_add(1))
            .map_err(|_| Error::resource_limit("unable to allocate selected column IDs", None))?;
        let positions = selection.selected.iter().copied().chain(selection.primary);
        for position in positions {
            let column = self
                .schema
                .columns()
                .get(position)
                .ok_or_else(|| Error::internal("column index is outside the schema"))?;
            if !ids.contains(&column.id()) {
                ids.push(column.id());
            }
        }
        Ok(ids)
    }

    /// Read and validate the frame holding the block at `index` against this
    /// snapshot's captured file extent.
    fn frame_at(&self, file: &mut File, index: usize) -> Result<frame::FrameMetadata> {
        self.frame_at_extent(file, self.file_metadata.file_size, index)
    }

    /// Read and validate the frame holding the block at `index` against
    /// `file_size`.
    ///
    /// Because every committed block ends at or before both the snapshot extent
    /// and a refresh's `observed_size`, `FrameRead::IncompleteTail` can occur
    /// only when a valid rewritten prefix at `block.file_offset()` now declares
    /// a longer frame than fits within `file_size`, which is an in-place
    /// replacement rather than a short read.
    fn frame_at_extent(
        &self,
        file: &mut File,
        file_size: u64,
        index: usize,
    ) -> Result<frame::FrameMetadata> {
        let block = self.blocks.get(index).ok_or_else(|| {
            Error::invalid_argument(format!(
                "block index {index} is past the {} blocks in this snapshot",
                self.blocks.len()
            ))
        })?;
        match frame::read_frame(
            file,
            file_size,
            block.file_offset(),
            block.sequence(),
            self.limits,
        )? {
            FrameRead::Complete(frame) => {
                if frame.fingerprint != block.fingerprint
                    || frame.total_length != block.total_length()
                {
                    return Err(identity::replaced(&self.path));
                }
                Ok(frame)
            }
            FrameRead::IncompleteTail => Err(identity::replaced(&self.path)),
        }
    }

    /// The base row ID the block at `index` must declare, when the file
    /// enables implicit row IDs.
    ///
    /// The discovery walk already proved this value is the checked sum of the
    /// row counts of every block before it, and refused the file otherwise, so
    /// the stored value *is* that sum. Re-deriving it here would add no
    /// guarantee and would make a scan quadratic in its block count — which a
    /// long-lived [`Tail`] feels directly, since it accumulates blocks for as
    /// long as it follows.
    fn expected_base_row_id(&self, index: usize) -> Option<u64> {
        self.blocks.get(index).and_then(BlockMetadata::base_row_id)
    }
}
