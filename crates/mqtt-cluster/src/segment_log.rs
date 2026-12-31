//! An append-only segment log (ADR 0078 T1).
//!
//! The durable store a replica needs is a *change log*, not an index:
//! `ReplicaState` holds every live entry in memory and reads its file once, at
//! open. So the file only has to record, in order, what changed — and the only
//! cost a commit should pay is the device flush. This module is that log:
//! payload-agnostic records (a kind byte and bytes) appended in batches, one
//! `write` and one `fdatasync` per batch, replayed in order at open.
//!
//! ## Format
//!
//! A log is a directory of **segments**, `seg-<first-lsn>.log`, each written
//! full of zeros and flushed before its first record, so its unwritten tail
//! reads as zeros. Zeros are WRITTEN, not reserved: a record then overwrites
//! blocks that are already allocated and inside the file size, so its
//! `fdatasync` flushes data alone. A sparse (`set_len`) or `fallocate`d
//! segment makes every flush also commit the filesystem journal — for the
//! block allocation or the unwritten-extent conversion — which measured (#693,
//! ext4) as 3 device writes per batch against 2, and 2–4× the flush tail.
//! Segments start at [`FIRST_SEGMENT_BYTES`] and double on each roll up to the
//! configured size: a small log costs a small file, and a node under a tight
//! per-file limit comes up before its first segment is anywhere near it. A
//! segment that begins with head records is larger by about their length, so
//! that a segment's room lies behind them: exactly so where it is made at the
//! roll, and between half and twice that room where the one prepared ahead, for
//! the head of the roll before, is taken. The
//! next segment is zeroed on a background thread once the active one is half
//! full, so a roll is a rename, not a 64 MiB write on the ack path. A segment
//! is a run of records:
//!
//! ```text
//! [len: u32 BE][crc32c: u32 BE][kind: u8][lsn: u64 BE][payload: len bytes]
//! ```
//!
//! `crc32c` covers `kind ++ lsn ++ payload`. `kind` 0 is reserved: a zero header
//! is the end of the written region. LSNs are consecutive across the whole log.
//!
//! ## Crash safety
//!
//! - **Persist before ack.** [`SegmentLog::append`] returns only after the
//!   batch is flushed; a caller acks after that, exactly as a redb
//!   `Durability::Immediate` commit.
//! - **Torn tail.** Replay stops at the first record that is not valid — bad
//!   CRC, an LSN out of sequence, a length past the segment. In the LAST
//!   segment that is a torn batch, never acked, and the log resumes there. In
//!   any earlier segment it is corruption and the open fails.
//! - **No ghosts.** A crash can persist a later part of an unacked batch and
//!   not its start. Records beyond the torn point can then be intact and, with
//!   equal record sizes, sit exactly where the next valid record would — an
//!   LSN check alone would replay them. Replayed, a ghost append could overwrite
//!   a newer entry. So recovery zeroes the rest of the segment from the valid
//!   end, and flushes that, before anything is written again.
//! - **Durable files.** A new segment is zeroed, given its head, flushed,
//!   named and its directory flushed, before any batch is written into it: an
//!   acked batch can never live in a file whose own creation was not durable,
//!   and a segment that has its name has its whole head. A segment being made
//!   lives under a name the open ignores and removes.
//!
//! ## A step that fails
//!
//! A full disk, a descriptor that is not to be had, a device error: the process
//! goes on, so what the failed step left must break nothing later.
//!
//! - **A roll** changes nothing here before the new segment has its name, and
//!   the name comes last. A roll that fails leaves the log as it was.
//! - **A batch** that fails may have left bytes behind the valid end. They are
//!   zeroed before the next write and before the segment stops being the last;
//!   until that works, every write is refused. Left there, they could be read
//!   back behind a shorter batch, or fail the open from a segment that is no
//!   longer the last.
//! - **The directory's flush**, after a name was made or removed: the log is
//!   closed to writes until it is opened again ([`LogError::Closed`]). Whether
//!   the name outlives a crash is then unknown, and no later flush tells.
//! - **A dropped prefix** is forgotten file by file, each once it is gone.

use std::fs::{File, OpenOptions};
use std::io::Read;
use std::path::{Path, PathBuf};

/// Log sequence number: the position of a record in the whole log, from 1.
pub type Lsn = u64;

/// Record header: `len` (4) + `crc32c` (4) + `kind` (1) + `lsn` (8).
pub const HEADER_BYTES: usize = 17;

/// The largest payload one record may carry. A bound so a corrupt `len` can
/// never make replay allocate or seek absurdly.
pub const MAX_PAYLOAD: usize = 64 << 20;

/// The default segment size (ADR 0078 §1): the room segments grow to. A segment
/// that begins with head records is longer by about their length.
pub const DEFAULT_SEGMENT_BYTES: u64 = 64 << 20;

/// The size of a log's first segment; each roll doubles the room, up to the
/// configured segment size.
pub const FIRST_SEGMENT_BYTES: u64 = 1 << 20;

/// The name a segment has while it is being zeroed, before a roll renames it.
const SPARE_NAME: &str = "seg-spare.tmp";

/// Zeros written per call when preparing a segment.
const ZERO_CHUNK: usize = 1 << 20;

/// Errors from the segment log.
#[derive(Debug, thiserror::Error)]
pub enum LogError {
    /// An I/O error, with what was being done.
    #[error("segment log {context}: {source}")]
    Io {
        /// What the log was doing.
        context: String,
        /// The underlying error.
        #[source]
        source: std::io::Error,
    },
    /// A record before the log's tail failed validation — real corruption, not
    /// a torn write.
    #[error("segment log corrupt in {segment}: {detail} at byte {offset}")]
    Corrupt {
        /// The segment file.
        segment: String,
        /// The byte offset of the bad record.
        offset: u64,
        /// What was wrong.
        detail: String,
    },
    /// Kind 0 is reserved for "unwritten".
    #[error("record kind 0 is reserved")]
    ReservedKind,
    /// A payload over [`MAX_PAYLOAD`].
    #[error("record payload of {0} bytes exceeds the {MAX_PAYLOAD}-byte limit")]
    TooLarge(usize),
    /// A change of the log's directory could not be flushed, with the failure:
    /// the log takes no more writes until it is opened again.
    #[error("segment log takes no more writes until it is opened again: {0}")]
    Closed(String),
}

fn io(context: impl Into<String>) -> impl FnOnce(std::io::Error) -> LogError {
    let context = context.into();
    move |source| LogError::Io { context, source }
}

/// CRC-32C (Castagnoli), table-driven — in-house so the log adds no dependency.
#[must_use]
pub fn crc32c(data: &[u8]) -> u32 {
    crc32c_update(0, data)
}

fn crc32c_update(crc: u32, data: &[u8]) -> u32 {
    static TABLE: std::sync::OnceLock<[u32; 256]> = std::sync::OnceLock::new();
    let table = TABLE.get_or_init(|| {
        let mut t = [0u32; 256];
        for (i, slot) in (0u32..).zip(t.iter_mut()) {
            let mut c = i;
            for _ in 0..8 {
                c = if c & 1 == 1 {
                    0x82F6_3B78 ^ (c >> 1)
                } else {
                    c >> 1
                };
            }
            *slot = c;
        }
        t
    });
    let mut c = !crc;
    for b in data {
        c = table[((c ^ u32::from(*b)) & 0xff) as usize] ^ (c >> 8);
    }
    !c
}

fn record_crc(kind: u8, lsn: Lsn, payload: &[u8]) -> u32 {
    let mut head = [0u8; 9];
    head[0] = kind;
    head[1..].copy_from_slice(&lsn.to_be_bytes());
    crc32c_update(crc32c(&head), payload)
}

fn encode_into(buf: &mut Vec<u8>, kind: u8, lsn: Lsn, payload: &[u8]) {
    let len = u32::try_from(payload.len()).expect("payload bounded by MAX_PAYLOAD");
    buf.extend_from_slice(&len.to_be_bytes());
    buf.extend_from_slice(&record_crc(kind, lsn, payload).to_be_bytes());
    buf.push(kind);
    buf.extend_from_slice(&lsn.to_be_bytes());
    buf.extend_from_slice(payload);
}

fn segment_name(first: Lsn) -> String {
    format!("seg-{first:020}.log")
}

fn parse_segment_name(name: &str) -> Option<Lsn> {
    name.strip_prefix("seg-")?
        .strip_suffix(".log")?
        .parse()
        .ok()
}

/// A new log's first segment: made under the name an open removes, and named
/// when it is whole.
fn first_segment(dir: &Path, first: Lsn, bytes: u64) -> Result<(File, SegmentInfo), LogError> {
    let path = dir.join(segment_name(first));
    let made = make_spare(&dir.join(SPARE_NAME), bytes, false)?;
    #[cfg(test)]
    fault::hit(fault::Step::Name).map_err(io(format!("naming {}", path.display())))?;
    std::fs::rename(dir.join(SPARE_NAME), &path)
        .map_err(io(format!("naming {}", path.display())))?;
    let info = SegmentInfo {
        first,
        bytes: 0,
        path,
    };
    Ok((made.file, info))
}

/// The first LSN of every segment file in `dir`, in order.
fn segment_firsts(dir: &Path) -> Result<Vec<Lsn>, LogError> {
    let mut firsts: Vec<Lsn> = Vec::new();
    for entry in std::fs::read_dir(dir).map_err(io(format!("listing {}", dir.display())))? {
        // An entry that cannot be read fails the open. A segment left out of the
        // list would have the log go on below records that the segment holds.
        let name = entry
            .map_err(io(format!("listing {}", dir.display())))?
            .file_name();
        firsts.extend(name.to_str().and_then(parse_segment_name));
    }
    firsts.sort_unstable();
    Ok(firsts)
}

/// The directory, opened to be flushed. Unix exposes that; elsewhere there is
/// nothing to hold, and an entry is as durable as the filesystem makes it.
#[cfg(unix)]
fn open_dir(dir: &Path) -> Result<Option<File>, LogError> {
    File::open(dir)
        .map(Some)
        .map_err(io(format!("opening directory {}", dir.display())))
}

#[cfg(not(unix))]
fn open_dir(_: &Path) -> Result<Option<File>, LogError> {
    Ok(None)
}

/// Flush the directory: a new or removed entry is durable only once its
/// directory is flushed.
fn sync_dir(handle: Option<&File>, dir: &Path) -> Result<(), LogError> {
    let Some(handle) = handle else { return Ok(()) };
    #[cfg(test)]
    fault::hit(fault::Step::Dir).map_err(io(format!("syncing directory {}", dir.display())))?;
    sync_file(handle, true).map_err(io(format!("syncing directory {}", dir.display())))
}

/// One segment the log holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentInfo {
    /// The LSN of the segment's first record.
    pub first: Lsn,
    /// Bytes of valid records in it.
    pub bytes: u64,
    /// The file.
    pub path: PathBuf,
}

/// What [`SegmentLog::open`] found.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Recovery {
    /// Records replayed.
    pub records: u64,
    /// Bytes of a torn batch discarded at the tail (0 after a clean shutdown).
    pub torn_bytes: u64,
    /// Empty trailing segments removed (created, never written, before a crash).
    pub empty_segments_removed: usize,
}

/// An append-only segment log. One writer: not `Sync` by design — the caller
/// (the shard's writer task) owns it.
#[derive(Debug)]
pub struct SegmentLog {
    dir: PathBuf,
    /// The directory, held open for its flushes, so that one cannot fail for
    /// want of a file descriptor. `None` where a directory cannot be flushed.
    dir_handle: Option<File>,
    segment_bytes: u64,
    /// Every segment, oldest first; the last one is active.
    segments: Vec<SegmentInfo>,
    active: File,
    /// The active segment's size: a batch that would pass it rolls.
    active_bytes: u64,
    /// How many bytes of head records the active segment began with
    /// ([`roll`](Self::roll)): its size beyond the room it was given, and what the
    /// next segment is prepared with beside its own room.
    head_bytes: u64,
    /// How long the caller says its next head will be
    /// ([`expect_head`](Self::expect_head)), for the segment prepared before a
    /// roll of this process has shown it.
    head_hint: u64,
    next_lsn: Lsn,
    buf: Vec<u8>,
    /// The next segment, being zeroed on a background thread.
    spare: Option<std::thread::JoinHandle<Result<Spare, LogError>>>,
    /// The end of what a batch that failed may have left behind the valid end of
    /// the active segment; 0 when there is nothing. [`settle`](Self::settle)
    /// clears it.
    dirty_to: u64,
    /// Set when a change of the directory could not be flushed: the log takes no
    /// more writes until it is opened again, and this says why.
    closed: Option<String>,
    /// Set when the disk had no room for a whole segment. Segments are then made
    /// at the first size, ahead and at the roll, until a drop gives room back:
    /// asked for a whole one again at every roll, the zeroing would fill the disk
    /// for a moment each time, for every store on it.
    cramped: bool,
}

/// A zeroed, flushed segment waiting under [`SPARE_NAME`] for a roll.
#[derive(Debug)]
struct Spare {
    file: File,
    bytes: u64,
}

impl SegmentLog {
    /// Open (or create) the log in `dir`, replaying every valid record, in LSN
    /// order, into `visit(lsn, kind, payload)`.
    ///
    /// # Errors
    /// I/O failures, corruption before the tail, a segment sequence with a gap,
    /// or an error returned by `visit` (which aborts the open).
    pub fn open(
        dir: impl AsRef<Path>,
        segment_bytes: u64,
        mut visit: impl FnMut(Lsn, u8, &[u8]) -> Result<(), LogError>,
    ) -> Result<(Self, Recovery), LogError> {
        let dir = dir.as_ref().to_path_buf();
        std::fs::create_dir_all(&dir).map_err(io(format!("creating {}", dir.display())))?;
        let dir_handle = open_dir(&dir)?;
        let segment_bytes = segment_bytes.max(HEADER_BYTES as u64 * 4);
        let first_bytes = FIRST_SEGMENT_BYTES.min(segment_bytes);
        // A segment a crash left half-made: never named, so no batch is in it.
        match std::fs::remove_file(dir.join(SPARE_NAME)) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                return Err(io(format!("removing {SPARE_NAME}"))(e));
            }
            _ => {}
        }
        let firsts = segment_firsts(&dir)?;

        let mut recovery = Recovery::default();
        let mut segments: Vec<SegmentInfo> = Vec::with_capacity(firsts.len());
        let mut expected: Option<Lsn> = None;
        let count = firsts.len();
        for (i, first) in firsts.into_iter().enumerate() {
            let last = i + 1 == count;
            let path = dir.join(segment_name(first));
            if let Some(exp) = expected {
                if first != exp {
                    return Err(LogError::Corrupt {
                        segment: path.display().to_string(),
                        offset: 0,
                        detail: format!(
                            "segment starts at LSN {first}, the log continues at {exp}"
                        ),
                    });
                }
            }
            let mut bytes = Vec::new();
            File::open(&path)
                .and_then(|mut f| f.read_to_end(&mut bytes))
                .map_err(io(format!("reading {}", path.display())))?;
            let (valid, next, n, stop) = scan(&bytes, first, &mut visit)?;
            recovery.records += n;
            if let Some(detail) = stop {
                if !last {
                    return Err(LogError::Corrupt {
                        segment: path.display().to_string(),
                        offset: valid as u64,
                        detail,
                    });
                }
            }
            if last && n == 0 && i > 0 {
                // Created by a roll that crashed before its first flush: nothing
                // in it was ever acked. Drop it; the previous segment is active,
                // with the tail that was measured for it below.
                std::fs::remove_file(&path).map_err(io(format!("removing {}", path.display())))?;
                sync_dir(dir_handle.as_ref(), &dir)?;
                recovery.empty_segments_removed += 1;
                break;
            }
            // Anything non-zero past the valid end of the last segment is a
            // torn batch — whether the scan stopped on a bad record OR on a
            // zero header. The second is the sector-reorder shape: a crash
            // persisted a batch's later sectors and not its first, so the
            // valid end reads as a clean end of log while intact, unacked
            // records sit beyond it. Counting them makes the open zero them.
            // Measured for every segment, and kept for the one that ends up
            // active: that is the one before the last when the last is removed.
            let end = bytes[valid..]
                .iter()
                .rposition(|b| *b != 0)
                .map_or(valid, |p| valid + p + 1);
            recovery.torn_bytes = (end - valid) as u64;
            segments.push(SegmentInfo {
                first,
                bytes: valid as u64,
                path,
            });
            expected = Some(next);
        }

        let next_lsn = expected.unwrap_or(1);
        let (active, active_bytes) = if let Some(seg) = segments.last() {
            reopen_active(seg, recovery.torn_bytes, first_bytes)?
        } else {
            let (active, first) = first_segment(&dir, next_lsn, first_bytes)?;
            segments.push(first);
            (active, first_bytes)
        };
        // What was replayed is flushed before anything is built on it, and so is
        // every name: a record can have been read back from memory alone (a
        // process killed between a write and its flush), and a first segment that
        // an earlier open made may never have had its name flushed. This covers a
        // flush that never ran. One that FAILED can have left the pages marked
        // clean, and then this flush has nothing to write: after a device error,
        // a restart on the same boot and then a power cut, a batch read back here
        // can still be gone. Reading the file past the cache would close that.
        durable_sync(&active, true).map_err(io("flushing the active segment"))?;
        sync_dir(dir_handle.as_ref(), &dir)?;
        Ok((
            Self {
                dir,
                dir_handle,
                segment_bytes,
                segments,
                active,
                active_bytes,
                head_bytes: 0,
                head_hint: 0,
                next_lsn,
                buf: Vec::new(),
                spare: None,
                dirty_to: 0,
                closed: None,
                cramped: false,
            },
            recovery,
        ))
    }

    /// The LSN the next appended record will get.
    #[must_use]
    pub fn next_lsn(&self) -> Lsn {
        self.next_lsn
    }

    /// Every segment, oldest first; the last is the one being appended to.
    #[must_use]
    pub fn segments(&self) -> &[SegmentInfo] {
        &self.segments
    }

    /// The room segments grow to (the first is smaller; see
    /// [`FIRST_SEGMENT_BYTES`]). A file is longer than this by its head.
    #[must_use]
    pub fn segment_bytes(&self) -> u64 {
        self.segment_bytes
    }

    /// Total bytes of valid records across every segment.
    #[must_use]
    pub fn bytes(&self) -> u64 {
        self.segments.iter().map(|s| s.bytes).sum()
    }

    /// Bytes `records` would take encoded.
    #[must_use]
    pub fn encoded_len(records: &[(u8, &[u8])]) -> u64 {
        records
            .iter()
            .map(|(_, p)| (HEADER_BYTES + p.len()) as u64)
            .sum()
    }

    /// Whether appending `bytes` more would start a new segment. Never from a
    /// segment that holds its head and nothing else: the next one would hold as
    /// little, and a batch larger than a segment's room would start one for every
    /// time it is tried.
    #[must_use]
    pub fn would_roll(&self, bytes: u64) -> bool {
        let used = self.segments.last().map_or(0, |s| s.bytes);
        used > self.head_bytes && used + bytes > self.active_bytes
    }

    /// Tell the log how long the caller's next head will be. After an open the
    /// log has seen no head, and the segment it prepares ahead would have no room
    /// for one.
    pub fn expect_head(&mut self, bytes: u64) {
        self.head_hint = bytes;
    }

    /// The room the next segment is created with, behind whatever head it begins
    /// with: double the active one's, up to the configured size. The first size
    /// while the disk is known to have no room for more.
    fn next_bytes(&self) -> u64 {
        let least = FIRST_SEGMENT_BYTES.min(self.segment_bytes);
        if self.cramped {
            return least;
        }
        (self.active_bytes.saturating_sub(self.head_bytes))
            .saturating_mul(2)
            .min(self.segment_bytes)
            .max(least)
    }

    /// The active segment's file, for an error's text.
    fn active_name(&self) -> String {
        self.segments
            .last()
            .map_or_else(String::new, |s| s.path.display().to_string())
    }

    /// Refuse when the log is closed to writes.
    fn usable(&self) -> Result<(), LogError> {
        match &self.closed {
            None => Ok(()),
            Some(why) => Err(LogError::Closed(why.clone())),
        }
    }

    /// Flush the directory after a name in it was made or removed. If that
    /// fails the log is closed to writes: whether the name outlives a crash is
    /// not known, a second flush that succeeds would not say either, and a batch
    /// written after it could be acknowledged in a file that is then gone, or
    /// beside one that comes back. An open takes the directory as it finds it,
    /// with nothing acknowledged since; nothing here can do as much.
    fn flush_dir(&mut self) -> Result<(), LogError> {
        let flushed = sync_dir(self.dir_handle.as_ref(), &self.dir);
        if let Err(e) = &flushed {
            tracing::error!(
                dir = %self.dir.display(),
                error = %e,
                "a directory of the replica log could not be flushed: this node stores no more \
                 durable writes in it until it is restarted. The other copies go on; where they \
                 are not a write quorum, durable publishes of its groups are refused. Check the \
                 disk, then restart this node: the start checks the log, and the node catches \
                 up from its peers"
            );
            self.closed = Some(e.to_string());
        }
        flushed
    }

    /// Clear what a batch that failed left behind the valid end of the active
    /// segment, before anything else is written there and before the segment
    /// stops being the last. Left in place, its bytes could be read back as
    /// records behind a shorter batch, or stand in a segment that is no longer
    /// the last, where an open takes anything but zeros for corruption.
    ///
    /// A failed write that made the file longer gives the length back. The zeros
    /// are written again every time this is tried: a flush that failed may have
    /// left nothing to flush, and one that then succeeds proves nothing.
    fn settle(&mut self) -> Result<(), LogError> {
        if self.dirty_to == 0 {
            return Ok(());
        }
        let valid = self.segments.last().map_or(0, |s| s.bytes);
        let keep = self.active_bytes.max(valid);
        let cleared = self
            .active
            .metadata()
            .and_then(|m| {
                if m.len() > keep {
                    self.active.set_len(keep)?;
                }
                zero_fill(&self.active, valid, self.dirty_to.min(keep), false)
            })
            .and_then(|()| durable_sync(&self.active, true));
        if let Err(e) = cleared {
            return Err(io(format!(
                "clearing a failed write in {}",
                self.active_name()
            ))(e));
        }
        self.dirty_to = 0;
        Ok(())
    }

    /// The next segment, still under the spare's name: zeroed, with `head` at
    /// its start from LSN `first`, flushed. The prepared one if it fits
    /// ([`spare_fits`]), else one zeroed here with `room` bytes behind the head
    /// (which also surfaces a failed preparation's error).
    fn build(&mut self, first: Lsn, room: u64, head: &[(u8, &[u8])]) -> Result<Spare, LogError> {
        let head_bytes = Self::encoded_len(head);
        let prepared = match self.spare.take().map(std::thread::JoinHandle::join) {
            Some(Ok(Ok(spare))) if spare_fits(spare.bytes, room, head_bytes) => Some(spare),
            Some(Ok(Err(e))) => {
                // The zeroing below retries it and surfaces a real failure.
                tracing::warn!(error = %e, "preparing the next segment in the background failed");
                // A disk without room shows there first. It is remembered as when
                // it shows here, and no whole segment is tried again at this roll.
                self.cramped |= is_full(&e);
                None
            }
            _ => None,
        };
        let room = if self.cramped {
            room.min(FIRST_SEGMENT_BYTES.min(self.segment_bytes))
        } else {
            room
        };
        let spare = match prepared {
            Some(spare) => spare,
            // Made anew, which empties whatever the name holds: a prepared one
            // that does not fit, or one that a failed roll wrote a head into.
            None => self.make_segment(room, head_bytes)?,
        };
        if !head.is_empty() {
            self.buf.clear();
            for (lsn, (kind, payload)) in (first..).zip(head) {
                encode_into(&mut self.buf, *kind, lsn, payload);
            }
            put(&spare.file, &self.buf, 0)
                .and_then(|()| durable_sync(&spare.file, false))
                .map_err(io(format!("writing the head of {}", segment_name(first))))?;
        }
        Ok(spare)
    }

    /// A segment zeroed here, under the spare's name, with `room` bytes behind
    /// `head` bytes. On a disk without that much room, one with a first segment's
    /// room: the log then goes on in small segments, takes the removals that give
    /// room back, and drops what is dead, where it would else refuse every batch
    /// that needs a segment. The log remembers it ([`cramped`](Self::cramped)) and
    /// asks for no larger segment until a drop has given room back: the attempt
    /// that fails fills the disk for a moment, and is not made at every roll.
    fn make_segment(&mut self, room: u64, head: u64) -> Result<Spare, LogError> {
        let path = self.dir.join(SPARE_NAME);
        let least = FIRST_SEGMENT_BYTES.min(self.segment_bytes);
        match make_spare(&path, room.saturating_add(head), false) {
            Err(full) if is_full(&full) && room > least => {
                tracing::warn!(
                    dir = %self.dir.display(),
                    "no room for a whole segment of the replica log; small ones are made until segments are dropped"
                );
                self.cramped = true;
                make_spare(&path, least.saturating_add(head), false)
            }
            made => made,
        }
    }

    /// Start zeroing the segment after the active one, if it is not already
    /// being zeroed.
    fn prepare_spare(&mut self) {
        if self.spare.is_some() {
            return;
        }
        #[cfg(test)]
        if fault::spares_off() {
            return;
        }
        let path = self.dir.join(SPARE_NAME);
        // With room for a head as long as the last one, or as the caller expects
        // where this process has rolled none yet: heads change slowly, and a roll
        // takes a spare that is somewhat off ([`spare_fits`]).
        let head = self.head_bytes.max(self.head_hint);
        let bytes = self.next_bytes().saturating_add(head);
        #[cfg(test)]
        let full = fault::spare_is_full();
        // No thread (resource exhaustion) just means the roll zeroes inline.
        self.spare = std::thread::Builder::new()
            .name("segment-zero".into())
            .spawn(move || {
                #[cfg(test)]
                if full {
                    let full = std::io::ErrorKind::StorageFull;
                    return Err(io("zeroing the next segment")(full.into()));
                }
                make_spare(&path, bytes, true)
            })
            .ok();
    }

    /// Start a new segment with `head` as its first records, flushed. A caller
    /// that must re-state metadata at every segment head (ADR 0078 T3) passes it
    /// here. Returns the new segment's first LSN.
    ///
    /// The segment is built under the name an open removes, head and all, and
    /// gets its own name only when it is whole and flushed; nothing here changes
    /// before that. So a roll that fails, whatever stopped it, leaves the log as
    /// it was, with no file under the segment's name; and a segment that has its
    /// name has its whole head, also after a crash. A roll from an active segment
    /// that holds nothing takes that segment's place.
    ///
    /// The segment is larger by the head's length, or by that of the head before
    /// where a prepared one is taken ([`spare_fits`]): the room behind the head is
    /// what a segment's size stands for. A head that filled the segment would leave
    /// every later batch to start another, each with the whole head written again.
    ///
    /// # Errors
    /// As [`append`](Self::append). After a failure of the directory's flush the
    /// log is closed to writes until it is opened again.
    pub fn roll(&mut self, head: &[(u8, &[u8])]) -> Result<Lsn, LogError> {
        self.usable()?;
        Self::check(head)?;
        // The segment that stops being the last ends clean.
        self.settle()?;
        let first = self.next_lsn;
        let head_bytes = Self::encoded_len(head);
        let room = self.next_bytes();
        let tmp = self.dir.join(SPARE_NAME);
        let path = self.dir.join(segment_name(first));
        let named = self.build(first, room, head).and_then(|spare| {
            #[cfg(test)]
            fault::hit(fault::Step::Name).map_err(io(format!("naming {}", path.display())))?;
            std::fs::rename(&tmp, &path).map_err(io(format!("naming {}", path.display())))?;
            Ok(spare)
        });
        let spare = match named {
            Ok(spare) => spare,
            Err(e) => {
                // Nothing has the name and nothing here has changed. The file
                // goes, for the room it holds on a disk that may be full.
                let _ = std::fs::remove_file(&tmp);
                return Err(e);
            }
        };
        // Named, with its whole head: the active segment from here on.
        self.active = spare.file;
        self.active_bytes = spare.bytes;
        self.head_bytes = head_bytes;
        self.head_hint = 0;
        let info = SegmentInfo {
            first,
            bytes: head_bytes,
            path,
        };
        match self.segments.last_mut() {
            // An active segment that held nothing had this name, and the new
            // file took its place.
            Some(empty) if empty.first == first => *empty = info,
            _ => self.segments.push(info),
        }
        self.next_lsn = first + head.len() as Lsn;
        self.flush_dir()?;
        if head_bytes.saturating_mul(2) >= self.active_bytes {
            self.prepare_spare();
        }
        Ok(first)
    }

    /// Append `records` as one batch — one write, one flush — and return the
    /// LSN of the last. Nothing is acknowledged by the log before the flush;
    /// the caller acks after this returns. An empty batch is a no-op.
    ///
    /// Rolls to a new segment first when the batch would overflow the active
    /// one (with no head records — use [`would_roll`](Self::would_roll) and
    /// [`roll`](Self::roll) to control that).
    ///
    /// # Errors
    /// A reserved kind or oversized payload (nothing written), or an I/O
    /// failure — after which the batch must be treated as NOT durable. What a
    /// failed batch left in the file is cleared before the next write; while
    /// that cannot be done, every write is refused.
    pub fn append(&mut self, records: &[(u8, &[u8])]) -> Result<Lsn, LogError> {
        if records.is_empty() {
            return Ok(self.next_lsn - 1);
        }
        Self::check(records)?;
        if self.would_roll(Self::encoded_len(records)) {
            self.roll(&[])?;
        }
        self.write_batch(records)
    }

    /// [`append`](Self::append) into the active segment, whatever room it has: for the
    /// batch a caller's own [`roll`](Self::roll) was made for. A segment that begins
    /// with head records is not empty, so a batch larger than the rest of it would
    /// roll once more, into a segment without that head.
    ///
    /// A batch that does not fit makes the file longer than it was zeroed to. That one
    /// write pays for the blocks it adds, which zeroing a segment beforehand is there
    /// to avoid, and a reopen takes the longer file for the segment's size. Both are
    /// meant: the alternative is a segment without its head.
    ///
    /// # Errors
    /// As [`append`](Self::append).
    pub fn append_here(&mut self, records: &[(u8, &[u8])]) -> Result<Lsn, LogError> {
        if records.is_empty() {
            return Ok(self.next_lsn - 1);
        }
        Self::check(records)?;
        self.write_batch(records)
    }

    /// Whether the log would take `records`: no reserved kind, no payload over
    /// [`MAX_PAYLOAD`]. For a caller to ask before it rolls for them.
    ///
    /// # Errors
    /// [`LogError::ReservedKind`] or [`LogError::TooLarge`].
    pub fn check(records: &[(u8, &[u8])]) -> Result<(), LogError> {
        for (kind, payload) in records {
            if *kind == 0 {
                return Err(LogError::ReservedKind);
            }
            if payload.len() > MAX_PAYLOAD {
                return Err(LogError::TooLarge(payload.len()));
            }
        }
        Ok(())
    }

    fn write_batch(&mut self, records: &[(u8, &[u8])]) -> Result<Lsn, LogError> {
        self.usable()?;
        self.settle()?;
        self.buf.clear();
        let mut lsn = self.next_lsn;
        for (kind, payload) in records {
            encode_into(&mut self.buf, *kind, lsn, payload);
            lsn += 1;
        }
        let at = self
            .segments
            .last()
            .expect("the log always has an active segment")
            .bytes;
        let len = self.buf.len() as u64;
        // Marked before the write: whatever stops this batch, what it left is
        // cleared before anything else is written.
        self.dirty_to = at + len;
        let stored = put(&self.active, &self.buf, at)
            .map_err(|e| ("writing", e))
            .and_then(|()| {
                let synced = std::time::Instant::now();
                durable_sync(&self.active, false).map_err(|e| ("flushing", e))?;
                crate::stage_timing::record(crate::stage_timing::Stage::Fsync, synced.elapsed());
                Ok(())
            });
        if let Err((doing, e)) = stored {
            let e = io(format!("{doing} {}", self.active_name()))(e);
            // Once at once, so that a batch that was refused is seldom still in
            // the file when the process ends. The next write tries it again first.
            if let Err(again) = self.settle() {
                // Once for this batch. Every later write tries the clearing again
                // and is refused with its failure, which the caller logs.
                tracing::error!(
                    dir = %self.dir.display(),
                    error = %again,
                    "a batch that failed could not be cleared from its segment of the replica log: \
                     this store takes no write until it can be. Check the disk"
                );
            }
            return Err(e);
        }
        self.dirty_to = 0;
        let seg = self
            .segments
            .last_mut()
            .expect("the log always has an active segment");
        seg.bytes += len;
        let half_full = seg.bytes.saturating_mul(2) >= self.active_bytes;
        self.next_lsn = lsn;
        if half_full {
            self.prepare_spare();
        }
        Ok(lsn - 1)
    }

    /// Delete every segment whose first LSN is below `first` — a PREFIX of the
    /// log, never the active segment (ADR 0078 T3 decides when that is safe).
    /// Returns how many were removed.
    ///
    /// Oldest first, and a segment is forgotten only once its file is gone: one
    /// that could not be removed stays listed, with every segment after it, so
    /// that what is on the disk is always one unbroken run.
    ///
    /// # Errors
    /// I/O failures removing a file or flushing the directory. After a failure
    /// of the flush the log is closed to writes until it is opened again.
    pub fn drop_before(&mut self, first: Lsn) -> Result<usize, LogError> {
        self.usable()?;
        let doomed = self
            .segments
            .iter()
            .position(|s| s.first >= first)
            .unwrap_or(self.segments.len())
            .min(self.segments.len() - 1);
        let mut gone = 0;
        let mut stopped = None;
        for s in &self.segments[..doomed] {
            #[cfg(test)]
            let removed =
                fault::hit(fault::Step::Unlink).and_then(|()| std::fs::remove_file(&s.path));
            #[cfg(not(test))]
            let removed = std::fs::remove_file(&s.path);
            match removed {
                Ok(()) => gone += 1,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => gone += 1,
                Err(e) => {
                    stopped = Some(io(format!("removing {}", s.path.display()))(e));
                    break;
                }
            }
        }
        self.segments.drain(..gone);
        if gone > 0 {
            // Room was given back: the next segment may be a whole one again.
            self.cramped = false;
            if let Err(closed) = self.flush_dir() {
                if let Some(first) = &stopped {
                    // The earlier failure, which the caller is not given.
                    tracing::warn!(error = %first, "a segment of the replica log could not be removed");
                }
                return Err(closed);
            }
        }
        stopped.map_or(Ok(gone), Err)
    }
}

/// Reopen the last segment to append to, and its size. Everything after the
/// valid end — ghosts included — is zeroed by writing zeros, so the blocks
/// stay allocated; a segment shorter than a first one (a crash while it was
/// being zeroed) is filled out. The open flushes the file before any append.
fn reopen_active(seg: &SegmentInfo, torn: u64, first_bytes: u64) -> Result<(File, u64), LogError> {
    let f = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&seg.path)
        .map_err(io(format!("opening {}", seg.path.display())))?;
    let len = f.metadata().map_err(io("stat"))?.len();
    let torn_end = (seg.bytes + torn).min(len);
    let full = len.max(first_bytes);
    if torn_end > seg.bytes || full > len {
        zero_fill(&f, seg.bytes, torn_end.max(full), false)
            .map_err(io(format!("zeroing {}", seg.path.display())))?;
    }
    Ok((f, full))
}

/// Whether a spare of `spare` bytes serves a segment that begins with `head` bytes
/// of head records and is to have `room` bytes behind them. It was prepared for
/// the head of the roll before, so it is seldom exact. It serves while at least
/// half the room is left behind the head, and while it is not more than the room
/// again too large: a head that shrank by more than that is not worth a segment
/// several times the size.
fn spare_fits(spare: u64, room: u64, head: u64) -> bool {
    let least = head.saturating_add(room / 2);
    let most = head.saturating_add(room.saturating_mul(2));
    (least..=most).contains(&spare)
}

/// Whether the failure says the disk has no room.
fn is_full(e: &LogError) -> bool {
    matches!(e, LogError::Io { source, .. } if source.kind() == std::io::ErrorKind::StorageFull)
}

/// A file of `bytes` zeros under `path`, flushed: a segment before it has its
/// name. Whatever `path` held is emptied first. A failure takes the file away
/// again, for the room it holds on a disk that may be full.
fn make_spare(path: &Path, bytes: u64, trickle: bool) -> Result<Spare, LogError> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .open(path)
        .map_err(io(format!("creating {}", path.display())))?;
    let zeroed = zero_fill(&file, 0, bytes, trickle).and_then(|()| durable_sync(&file, true));
    if let Err(e) = zeroed {
        let _ = std::fs::remove_file(path);
        return Err(io(format!("zeroing {}", path.display()))(e));
    }
    Ok(Spare { file, bytes })
}

/// Write zeros over `[from, to)`: allocated, written blocks, unlike a hole.
/// `trickle` flushes each chunk as it goes — for zeroing beside a live
/// writer, whose next flush would otherwise queue behind the whole segment.
fn zero_fill(f: &File, from: u64, to: u64, trickle: bool) -> std::io::Result<()> {
    #[cfg(test)]
    fault::hit(fault::Step::Zero)?;
    let zeros = vec![0u8; ZERO_CHUNK];
    let mut at = from;
    while at < to {
        let n = usize::try_from(to - at).map_or(ZERO_CHUNK, |left| left.min(ZERO_CHUNK));
        write_all_at(f, &zeros[..n], at)?;
        if trickle {
            sync_file(f, false)?;
        }
        at += n as u64;
    }
    Ok(())
}

impl Drop for SegmentLog {
    fn drop(&mut self) {
        // No zeroing may outlive the log: a reopen removes the spare's name.
        if let Some(spare) = self.spare.take() {
            let _ = spare.join();
        }
    }
}

/// A batch's or a head's bytes into `f` at `at`.
fn put(f: &File, buf: &[u8], at: u64) -> std::io::Result<()> {
    #[cfg(test)]
    {
        if let Some(part) = fault::part() {
            write_all_at(f, &buf[..part.min(buf.len())], at)?;
            return Err(std::io::Error::other(
                "a write cut short by the test, as on a full disk",
            ));
        }
        fault::hit(fault::Step::Write)?;
    }
    write_all_at(f, buf, at)
}

/// Flush a file of the log: [`sync_file`], and the place where a test puts a
/// fault in.
fn durable_sync(f: &File, all: bool) -> std::io::Result<()> {
    #[cfg(test)]
    fault::hit(fault::Step::Flush)?;
    sync_file(f, all)
}

/// Every data/metadata sync in the segment log goes through here, so the diagnostic
/// stand-in (`diag-simulated-fsync`, see `stage_timing`) covers all of them — a hot path
/// on a simulated barrier racing background syncs on the real device would measure the
/// device again. A normal build compiles this to the plain call.
fn sync_file(f: &File, all: bool) -> std::io::Result<()> {
    if let Some(d) = crate::stage_timing::simulated_fsync() {
        std::thread::sleep(d);
        return Ok(());
    }
    if all {
        f.sync_all()
    } else {
        f.sync_data()
    }
}

#[cfg(unix)]
fn write_all_at(f: &File, buf: &[u8], offset: u64) -> std::io::Result<()> {
    use std::os::unix::fs::FileExt;
    f.write_all_at(buf, offset)
}

#[cfg(not(unix))]
fn write_all_at(f: &File, buf: &[u8], offset: u64) -> std::io::Result<()> {
    use std::io::{Seek, SeekFrom, Write};
    let mut f = f;
    f.seek(SeekFrom::Start(offset))?;
    f.write_all(buf)
}

/// Scan one segment's bytes from `first`. Returns the valid length, the next
/// LSN, the number of records visited, and — if the scan stopped on an invalid
/// record rather than at the zero tail — why.
#[allow(clippy::type_complexity)]
fn scan(
    bytes: &[u8],
    first: Lsn,
    visit: &mut impl FnMut(Lsn, u8, &[u8]) -> Result<(), LogError>,
) -> Result<(usize, Lsn, u64, Option<String>), LogError> {
    let mut pos = 0usize;
    let mut lsn = first;
    let mut n = 0u64;
    loop {
        let rest = &bytes[pos..];
        if rest.len() < HEADER_BYTES || rest[..HEADER_BYTES].iter().all(|b| *b == 0) {
            return Ok((pos, lsn, n, None));
        }
        let len = u32::from_be_bytes(rest[0..4].try_into().expect("4")) as usize;
        let crc = u32::from_be_bytes(rest[4..8].try_into().expect("4"));
        let kind = rest[8];
        let rec_lsn = Lsn::from_be_bytes(rest[9..17].try_into().expect("8"));
        let why = if kind == 0 {
            Some("a reserved kind".to_string())
        } else if len > MAX_PAYLOAD || HEADER_BYTES + len > rest.len() {
            Some(format!("a length of {len} past the segment"))
        } else if rec_lsn != lsn {
            Some(format!("LSN {rec_lsn} where {lsn} was due"))
        } else if record_crc(kind, rec_lsn, &rest[HEADER_BYTES..HEADER_BYTES + len]) != crc {
            Some("a checksum mismatch".to_string())
        } else {
            None
        };
        if let Some(why) = why {
            return Ok((pos, lsn, n, Some(why)));
        }
        visit(lsn, kind, &rest[HEADER_BYTES..HEADER_BYTES + len])?;
        pos += HEADER_BYTES + len;
        lsn += 1;
        n += 1;
    }
}

/// Faults for the tests of this file and of the replica log: a step of this
/// thread's file work fails at a chosen moment. Each thread has its own plan,
/// so tests do not touch each other's, and the thread that zeroes the next
/// segment in the background has none.
#[cfg(test)]
pub(crate) mod fault {
    use std::cell::{Cell, RefCell};

    /// A step of the log's file work.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub(crate) enum Step {
        /// Zeros written over a range.
        Zero,
        /// A batch's or a head's bytes written.
        Write,
        /// A file flushed.
        Flush,
        /// A segment given its name.
        Name,
        /// The directory flushed.
        Dir,
        /// A segment's file removed.
        Unlink,
    }

    thread_local! {
        static PLAN: RefCell<Vec<(Step, u32)>> = const { RefCell::new(Vec::new()) };
        static ANY: Cell<u32> = const { Cell::new(0) };
        static PART: Cell<Option<usize>> = const { Cell::new(None) };
        static STEPS: Cell<u32> = const { Cell::new(0) };
        static FIRED: RefCell<Vec<Step>> = const { RefCell::new(Vec::new()) };
        static NO_SPARE: Cell<bool> = const { Cell::new(false) };
        static SPARE_FULL: Cell<bool> = const { Cell::new(false) };
    }

    /// No segment is prepared ahead by a log of this thread, so that every roll
    /// makes its segment on this thread, where the plan is.
    pub(crate) fn no_spare() {
        NO_SPARE.with(|n| n.set(true));
    }

    pub(super) fn spares_off() -> bool {
        NO_SPARE.with(Cell::get)
    }

    /// The next segment that a log of this thread prepares ahead finds the disk
    /// without room, once: the background thread has no plan of its own.
    pub(crate) fn spare_full() {
        SPARE_FULL.with(|f| f.set(true));
    }

    pub(super) fn spare_is_full() -> bool {
        SPARE_FULL.with(Cell::take)
    }

    /// The steps that were failed since the last [`clear`], in order. A write
    /// that was cut short is not among them.
    pub(crate) fn fired() -> Vec<Step> {
        FIRED.with(|f| f.borrow().clone())
    }

    /// Fail the `nth` time from now that `step` is come to (1: the next time), once.
    pub(crate) fn at(step: Step, nth: u32) {
        PLAN.with(|p| p.borrow_mut().push((step, nth)));
    }

    /// Fail the `nth` step from now, whichever it is, once.
    pub(crate) fn nth(nth: u32) {
        ANY.with(|a| a.set(nth));
    }

    /// The next write of a batch or a head puts down its first `bytes` bytes and
    /// fails, as a write that runs out of room does.
    pub(crate) fn cut_write(bytes: usize) {
        PART.with(|p| p.set(Some(bytes)));
    }

    /// Faults for as long as the value lives: none at its start, none after it.
    pub(crate) struct Scope;

    impl Drop for Scope {
        fn drop(&mut self) {
            clear();
        }
    }

    /// Begin a test's faults: a clean plan now, and again when the value goes.
    pub(crate) fn scope() -> Scope {
        clear();
        Scope
    }

    /// No more faults, and the count of steps starts again.
    pub(crate) fn clear() {
        PLAN.with(|p| p.borrow_mut().clear());
        ANY.with(|a| a.set(0));
        PART.with(|p| p.set(None));
        STEPS.with(|s| s.set(0));
        FIRED.with(|f| f.borrow_mut().clear());
        NO_SPARE.with(|n| n.set(false));
        SPARE_FULL.with(|f| f.set(false));
    }

    /// How many steps this thread came to since the last [`clear`].
    pub(crate) fn steps() -> u32 {
        STEPS.with(Cell::get)
    }

    pub(super) fn hit(step: Step) -> std::io::Result<()> {
        STEPS.with(|s| s.set(s.get() + 1));
        let any = ANY.with(|a| {
            let left = a.get();
            a.set(left.saturating_sub(1));
            left == 1
        });
        let planned = PLAN.with(|p| {
            let mut due = false;
            p.borrow_mut().retain_mut(|(planned, left)| {
                if *planned != step {
                    return true;
                }
                *left -= 1;
                due |= *left == 0;
                *left > 0
            });
            due
        });
        if any || planned {
            FIRED.with(|f| f.borrow_mut().push(step));
            // Zeros that cannot be written are a disk without room.
            let kind = match step {
                Step::Zero => std::io::ErrorKind::StorageFull,
                _ => std::io::ErrorKind::Other,
            };
            return Err(std::io::Error::new(
                kind,
                format!("a fault the test put in at {step:?}"),
            ));
        }
        Ok(())
    }

    pub(super) fn part() -> Option<usize> {
        PART.with(Cell::take)
    }
}

#[cfg(test)]
mod tests {
    use super::fault::{self, Step};
    use super::*;
    use std::io::{Seek, SeekFrom};

    type Rec = (Lsn, u8, Vec<u8>);

    fn open(dir: &Path, seg: u64) -> (SegmentLog, Recovery, Vec<Rec>) {
        let mut seen = Vec::new();
        let (log, rec) = SegmentLog::open(dir, seg, |l, k, p| {
            seen.push((l, k, p.to_vec()));
            Ok(())
        })
        .unwrap();
        (log, rec, seen)
    }

    fn payload(i: u64, len: usize) -> Vec<u8> {
        (0..len)
            .map(|j| (i.wrapping_mul(31).wrapping_add(j as u64) & 0xff) as u8 | 1)
            .collect()
    }

    #[test]
    fn crc32c_matches_the_standard_check_value() {
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);
        assert_eq!(crc32c(b""), 0);
    }

    #[test]
    fn batches_replay_in_order_across_a_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, rec, seen) = open(dir.path(), DEFAULT_SEGMENT_BYTES);
        assert_eq!(
            (rec, seen.len(), log.next_lsn()),
            (Recovery::default(), 0, 1)
        );
        let a = payload(1, 40);
        let b = payload(2, 0); // an empty payload is a valid record
        assert_eq!(log.append(&[(1, &a), (2, &b)]).unwrap(), 2);
        assert_eq!(log.append(&[(3, &a)]).unwrap(), 3);
        assert_eq!(log.append(&[]).unwrap(), 3, "an empty batch is a no-op");
        drop(log);
        let (log, rec, seen) = open(dir.path(), DEFAULT_SEGMENT_BYTES);
        assert_eq!(rec.records, 3);
        assert_eq!(rec.torn_bytes, 0);
        assert_eq!(seen, vec![(1, 1, a.clone()), (2, 2, b), (3, 3, a)]);
        assert_eq!(log.next_lsn(), 4);
    }

    #[test]
    fn a_log_rolls_segments_and_replays_across_them_with_heads() {
        let dir = tempfile::tempdir().unwrap();
        let seg = 256;
        let (mut log, _, _) = open(dir.path(), seg);
        let mut want = Vec::new();
        for i in 0..20u64 {
            let p = payload(i, 30);
            if log.would_roll(SegmentLog::encoded_len(&[(1, &p)])) {
                let head = b"head".to_vec();
                let first = log.roll(&[(9, &head)]).unwrap();
                want.push((first, 9u8, head));
            }
            let l = log.append(&[(1, &p)]).unwrap();
            want.push((l, 1, p));
        }
        assert!(
            log.segments().len() > 3,
            "a 256 B segment holds a few 47 B records"
        );
        drop(log);
        let (log, _, seen) = open(dir.path(), seg);
        assert_eq!(seen, want);
        assert_eq!(log.next_lsn(), want.last().unwrap().0 + 1);
    }

    #[test]
    fn a_batch_larger_than_a_segment_still_lands_whole() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, _, _) = open(dir.path(), 256);
        let big = payload(7, 1000);
        log.append(&[(1, b"small")]).unwrap();
        log.append(&[(1, &big)]).unwrap();
        drop(log);
        let (_, _, seen) = open(dir.path(), 256);
        assert_eq!(seen[1], (2, 1, big));
    }

    /// A batch written right after a roll with head records stays in that segment,
    /// however much larger than it the batch is, and replays after the head in order.
    /// Through `append` it rolled once more and left the head a segment to itself.
    #[test]
    fn a_batch_appended_here_stays_with_the_head_it_follows() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, _, _) = open(dir.path(), 256);
        log.append(&[(1, b"before")]).unwrap();
        let big = payload(7, 1000);
        assert!(log.would_roll(SegmentLog::encoded_len(&[(1, &big)])));
        let head_at = log.roll(&[(2, b"head")]).unwrap();
        log.append_here(&[(1, &big), (1, b"after")]).unwrap();
        assert_eq!(log.segments().len(), 2, "the batch rolled again");
        assert_eq!(log.segments()[1].first, head_at);
        drop(log);
        let (mut log, _, seen) = open(dir.path(), 256);
        assert_eq!(log.segments().len(), 2);
        let kinds: Vec<u8> = seen.iter().map(|r| r.1).collect();
        assert_eq!(kinds, [1, 2, 1, 1]);
        assert_eq!(seen[2].2, big);
        // The segment is over its size. A reopen takes it as full, not as one with
        // room left: the next write starts a third.
        log.append(&[(1, b"next")]).unwrap();
        assert_eq!(
            log.segments().len(),
            3,
            "the oversized segment took another write"
        );
        drop(log);
        let (_, _, seen) = open(dir.path(), 256);
        assert_eq!(seen.len(), 5);
        assert_eq!(seen[4].2, b"next");
    }

    /// A head as long as three segments still has a segment's room behind it. Sized
    /// to its room alone, such a segment was full once its head was written: every
    /// later batch started another one and wrote the whole head again.
    #[test]
    fn a_segment_has_its_room_behind_a_head_of_any_length() {
        let dir = tempfile::tempdir().unwrap();
        let cap = 4096;
        let (mut log, _, _) = open(dir.path(), cap);
        log.append(&[(1, b"before")]).unwrap();
        let head = payload(3, 3 * 4096);
        let head_at = log.roll(&[(2, &head)]).unwrap();
        let small = payload(5, 100);
        let each = SegmentLog::encoded_len(&[(1, &small)]);
        for _ in 0..cap / each {
            assert!(!log.would_roll(each), "no room behind the head");
            log.append(&[(1, &small)]).unwrap();
        }
        assert_eq!(log.segments().len(), 2, "a batch began another segment");
        assert_eq!(log.segments()[1].first, head_at);
        assert!(log.would_roll(each), "more than the room it was given");
        let whole = cap + SegmentLog::encoded_len(&[(2, &head)]);
        assert_eq!(len(&log.segments()[1].path), whole);
        // The next segment is prepared for a head as long: a roll takes it as it is,
        // though its head is a little longer.
        let longer = payload(3, 3 * 4096 + 64);
        log.roll(&[(2, &longer)]).unwrap();
        assert_eq!(
            len(&log.segments()[2].path),
            whole,
            "the spare was not taken"
        );
        assert!(!log.would_roll(each));
        drop(log);
        let (_, _, seen) = open(dir.path(), cap);
        let heads = seen.iter().filter(|record| record.1 == 2).count();
        assert_eq!(heads, 2, "a head is missing after a reopen");
    }

    /// Which prepared segment a roll takes: one that leaves at least half the room
    /// behind the head, and is not more than the room again too large.
    #[test]
    fn a_spare_serves_a_head_that_changed_a_little() {
        let room = 64 << 20;
        assert!(spare_fits(room, room, 0), "no head: the size it always had");
        assert!(spare_fits(room + 1000, room, 1000), "the same head");
        assert!(spare_fits(room + 1000, room, 1000 + room / 2));
        assert!(
            !spare_fits(room + 1000, room, 1001 + room / 2),
            "less than half the room"
        );
        assert!(
            spare_fits(4 * room, room, 2 * room),
            "a head that shrank by the room"
        );
        assert!(
            !spare_fits(4 * room + 1, room, 2 * room),
            "a head that shrank by more"
        );
        assert!(
            !spare_fits(room / 2 - 1, room, 0),
            "a spare of an earlier, smaller size"
        );
    }

    /// Cut the last batch mid-write, as a crash would: the log resumes at the
    /// last whole record, and what was torn is gone, not half-replayed.
    #[test]
    fn a_torn_tail_is_discarded_and_the_log_resumes_there() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, _, _) = open(dir.path(), DEFAULT_SEGMENT_BYTES);
        log.append(&[(1, &payload(1, 50))]).unwrap();
        let end = log.segments()[0].bytes;
        log.append(&[(1, &payload(2, 50)), (1, &payload(3, 50))])
            .unwrap();
        let path = log.segments()[0].path.clone();
        drop(log);
        // The second batch's first record loses its last byte.
        corrupt(&path, end + HEADER_BYTES as u64 + 49);
        let (mut log, rec, seen) = open(dir.path(), DEFAULT_SEGMENT_BYTES);
        assert_eq!(seen.len(), 1);
        assert!(rec.torn_bytes > 0);
        assert_eq!(log.next_lsn(), 2);
        log.append(&[(1, &payload(4, 50))]).unwrap();
        drop(log);
        let (_, rec, seen) = open(dir.path(), DEFAULT_SEGMENT_BYTES);
        assert_eq!(rec.torn_bytes, 0, "the recovered log is clean");
        assert_eq!(seen.iter().map(|r| r.0).collect::<Vec<_>>(), vec![1, 2]);
        assert_eq!(seen[1].2, payload(4, 50));
    }

    /// The case an LSN check cannot catch: equal-sized records, the FIRST of a
    /// torn batch lost, the rest intact on disk. After recovery appends fewer
    /// records, the old intact ones sit exactly where the next record would be,
    /// with exactly the next LSN. They were never acked and must never replay.
    #[test]
    fn intact_records_after_a_torn_one_never_come_back() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, _, _) = open(dir.path(), DEFAULT_SEGMENT_BYTES);
        log.append(&[(1, &payload(1, 64))]).unwrap();
        let end = log.segments()[0].bytes;
        let ghosts: Vec<Vec<u8>> = (10..14).map(|i| payload(i, 64)).collect();
        let refs: Vec<(u8, &[u8])> = ghosts.iter().map(|g| (1u8, g.as_slice())).collect();
        log.append(&refs).unwrap(); // LSN 2..=5
        let path = log.segments()[0].path.clone();
        drop(log);
        corrupt(&path, end + 5); // record 2's checksum: torn
        let (mut log, _, seen) = open(dir.path(), DEFAULT_SEGMENT_BYTES);
        assert_eq!(seen.len(), 1);
        log.append(&[(1, &payload(20, 64))]).unwrap(); // the new LSN 2
        drop(log);
        let (_, _, seen) = open(dir.path(), DEFAULT_SEGMENT_BYTES);
        assert_eq!(
            seen.iter().map(|r| r.0).collect::<Vec<_>>(),
            vec![1, 2],
            "old records 3..=5 would have lined up and replayed without the zeroing"
        );
        assert_eq!(seen[1].2, payload(20, 64));
    }

    /// The sector-reorder shape: a crash persisted a batch's LATER records and
    /// not its first, which reads as all zeros. The valid end then looks like a
    /// clean end of log — no bad record to stop on — while intact, unacked
    /// records sit past a zero gap, on exactly the next LSNs once a shorter
    /// append follows. They must be zeroed all the same.
    #[test]
    fn records_past_a_zeroed_first_record_never_come_back() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, _, _) = open(dir.path(), DEFAULT_SEGMENT_BYTES);
        log.append(&[(1, &payload(1, 64))]).unwrap();
        let end = log.segments()[0].bytes;
        let ghosts: Vec<Vec<u8>> = (10..14).map(|i| payload(i, 64)).collect();
        let refs: Vec<(u8, &[u8])> = ghosts.iter().map(|g| (1u8, g.as_slice())).collect();
        log.append(&refs).unwrap(); // LSN 2..=5
        let path = log.segments()[0].path.clone();
        drop(log);
        zero(&path, end, (HEADER_BYTES + 64) as u64); // record 2 never reached the disk
        let (mut log, rec, seen) = open(dir.path(), DEFAULT_SEGMENT_BYTES);
        assert_eq!(seen.len(), 1);
        assert!(
            rec.torn_bytes > 0,
            "the records past the zero gap are torn, not absent"
        );
        log.append(&[(1, &payload(20, 64))]).unwrap(); // the new LSN 2
        drop(log);
        let (_, _, seen) = open(dir.path(), DEFAULT_SEGMENT_BYTES);
        assert_eq!(seen.iter().map(|r| r.0).collect::<Vec<_>>(), vec![1, 2]);
        assert_eq!(seen[1].2, payload(20, 64));
    }

    #[test]
    fn corruption_before_the_tail_fails_the_open() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, _, _) = open(dir.path(), 256);
        for i in 0..12 {
            log.append(&[(1, &payload(i, 40))]).unwrap();
        }
        assert!(log.segments().len() >= 3);
        let first = log.segments()[0].path.clone();
        drop(log);
        corrupt(&first, HEADER_BYTES as u64 + 3);
        let err = SegmentLog::open(dir.path(), 256, |_, _, _| Ok(())).unwrap_err();
        assert!(matches!(err, LogError::Corrupt { .. }), "{err}");
    }

    #[test]
    fn an_empty_segment_from_a_crashed_roll_is_removed() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, _, _) = open(dir.path(), DEFAULT_SEGMENT_BYTES);
        log.append(&[(1, b"kept")]).unwrap();
        drop(log);
        // A roll that created and extended the next file, then crashed.
        let stray = dir.path().join(segment_name(2));
        File::create(&stray).unwrap().set_len(4096).unwrap();
        let (mut log, rec, seen) = open(dir.path(), DEFAULT_SEGMENT_BYTES);
        assert_eq!(rec.empty_segments_removed, 1);
        assert_eq!(seen.len(), 1);
        assert!(!stray.exists());
        assert_eq!(log.append(&[(1, b"next")]).unwrap(), 2);
    }

    #[test]
    fn a_gap_between_segments_is_corruption() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, _, _) = open(dir.path(), 256);
        for i in 0..12 {
            log.append(&[(1, &payload(i, 40))]).unwrap();
        }
        let middle = log.segments()[1].path.clone();
        drop(log);
        std::fs::remove_file(middle).unwrap();
        assert!(matches!(
            SegmentLog::open(dir.path(), 256, |_, _, _| Ok(())).unwrap_err(),
            LogError::Corrupt { .. }
        ));
    }

    #[test]
    fn dropping_a_prefix_keeps_the_rest_replayable() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, _, _) = open(dir.path(), 256);
        for i in 0..20 {
            log.append(&[(1, &payload(i, 40))]).unwrap();
        }
        let segs = log.segments().to_vec();
        assert!(segs.len() >= 4);
        let cut = segs[2].first;
        assert_eq!(log.drop_before(cut).unwrap(), 2);
        assert_eq!(
            log.drop_before(Lsn::MAX).unwrap(),
            segs.len() - 3,
            "never the active one"
        );
        let active_first = log.segments()[0].first;
        let next = log.next_lsn();
        drop(log);
        let (log, _, seen) = open(dir.path(), 256);
        assert_eq!(seen.first().map(|r| r.0), Some(active_first));
        assert_eq!(log.next_lsn(), next);
    }

    #[test]
    fn reserved_kinds_and_oversized_payloads_are_refused_unwritten() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, _, _) = open(dir.path(), DEFAULT_SEGMENT_BYTES);
        assert!(matches!(
            log.append(&[(0, b"x")]),
            Err(LogError::ReservedKind)
        ));
        let huge = vec![1u8; MAX_PAYLOAD + 1];
        assert!(matches!(
            log.append(&[(1, &huge)]),
            Err(LogError::TooLarge(_))
        ));
        assert_eq!(log.next_lsn(), 1);
    }

    /// Bytes of `path` backed by allocated blocks — below its length when the
    /// file has holes (a `set_len` segment), not when it was zeroed.
    #[cfg(unix)]
    fn allocated(path: &Path) -> u64 {
        use std::os::unix::fs::MetadataExt;
        std::fs::metadata(path).unwrap().blocks() * 512
    }

    fn len(path: &Path) -> u64 {
        std::fs::metadata(path).unwrap().len()
    }

    /// #693: a segment is written full of zeros, not left a hole, so an append
    /// overwrites allocated blocks and its flush commits no allocation. A torn
    /// tail is zeroed the same way: recovery must not punch the hole back.
    #[cfg(unix)]
    #[test]
    fn segments_are_zeroed_not_sparse_even_after_a_torn_tail() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, _, _) = open(dir.path(), DEFAULT_SEGMENT_BYTES);
        let path = log.segments()[0].path.clone();
        assert_eq!(len(&path), FIRST_SEGMENT_BYTES);
        assert!(
            allocated(&path) >= FIRST_SEGMENT_BYTES,
            "a hole at creation"
        );
        log.append(&[(1, &payload(1, 50))]).unwrap();
        let end = log.segments()[0].bytes;
        log.append(&[(1, &payload(2, 50))]).unwrap();
        drop(log);
        corrupt(&path, end + 5);
        let (_, rec, _) = open(dir.path(), DEFAULT_SEGMENT_BYTES);
        assert!(rec.torn_bytes > 0);
        assert_eq!(len(&path), FIRST_SEGMENT_BYTES);
        assert!(
            allocated(&path) >= FIRST_SEGMENT_BYTES,
            "a hole after recovery"
        );
    }

    /// Segments start small and double on each roll up to the configured size;
    /// every one is prepared ahead and named at the roll, never left behind.
    #[test]
    fn segments_double_from_the_first_size_up_to_the_configured_one() {
        let dir = tempfile::tempdir().unwrap();
        let cap = 4 * FIRST_SEGMENT_BYTES;
        let (mut log, _, _) = open(dir.path(), cap);
        let p = payload(1, 64 << 10);
        let mut want = Vec::new();
        while log.segments().len() < 5 {
            want.push(log.append(&[(1, &p)]).unwrap());
        }
        let sizes: Vec<u64> = log.segments().iter().map(|s| len(&s.path)).collect();
        let mib = FIRST_SEGMENT_BYTES;
        assert_eq!(sizes, vec![mib, 2 * mib, 4 * mib, 4 * mib, 4 * mib]);
        drop(log);
        assert!(
            !dir.path().join(SPARE_NAME).exists() || len(&dir.path().join(SPARE_NAME)) == cap,
            "a spare is only ever the next segment's size"
        );
        let (log, _, seen) = open(dir.path(), cap);
        assert_eq!(seen.iter().map(|r| r.0).collect::<Vec<_>>(), want);
        assert!(!dir.path().join(SPARE_NAME).exists(), "the open removes it");
        assert_eq!(
            len(&log.segments()[4].path),
            cap,
            "reopened at its own size"
        );
    }

    /// A crash while the first segment was being zeroed leaves it short and
    /// empty; the open fills it out rather than appending into a stub.
    #[test]
    fn a_first_segment_cut_short_while_zeroing_is_filled_out() {
        let dir = tempfile::tempdir().unwrap();
        let stub = dir.path().join(segment_name(1));
        File::create(&stub).unwrap().set_len(4096).unwrap();
        std::fs::write(dir.path().join(SPARE_NAME), b"half").unwrap();
        let (mut log, rec, seen) = open(dir.path(), DEFAULT_SEGMENT_BYTES);
        assert_eq!((rec.records, seen.len()), (0, 0));
        assert_eq!(len(&stub), FIRST_SEGMENT_BYTES);
        assert!(!dir.path().join(SPARE_NAME).exists());
        assert_eq!(log.append(&[(1, b"first")]).unwrap(), 1);
    }

    // ── a step that fails ──────────────────────────────────────────────────

    /// The kind of a record of the caller's, and of a head record, in these tests.
    const DATA: u8 = 1;
    const HEAD: u8 = 9;

    fn files(dir: &Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_str().unwrap().to_string())
            .collect();
        names.sort();
        names
    }

    fn kinds(seen: &[Rec]) -> Vec<u8> {
        seen.iter().map(|r| r.1).collect()
    }

    /// What a 1.3.0 binary's open makes of `dir`: the records it replays, or why it
    /// refuses the directory. Its rules, copied from the tag; the scan of one
    /// segment is the same code there and here. The spare's name is no segment's,
    /// and 1.3.0 removes it before it lists the directory.
    fn opens_as_1_3(dir: &Path) -> Result<Vec<Rec>, String> {
        let mut firsts: Vec<Lsn> = files(dir)
            .iter()
            .filter_map(|name| parse_segment_name(name))
            .collect();
        firsts.sort_unstable();
        let mut seen = Vec::new();
        let mut expected: Option<Lsn> = None;
        let count = firsts.len();
        for (i, first) in firsts.into_iter().enumerate() {
            let last = i + 1 == count;
            if let Some(exp) = expected {
                if first != exp {
                    return Err(format!(
                        "segment starts at LSN {first}, the log continues at {exp}"
                    ));
                }
            }
            let bytes = std::fs::read(dir.join(segment_name(first))).unwrap();
            let mut here = Vec::new();
            let (_, next, n, stop) = scan(&bytes, first, &mut |l, k, p: &[u8]| {
                here.push((l, k, p.to_vec()));
                Ok(())
            })
            .unwrap();
            if let Some(detail) = stop {
                if !last {
                    return Err(format!("{detail} in the segment at LSN {first}"));
                }
            }
            if last && n == 0 && i > 0 {
                break;
            }
            seen.extend(here);
            expected = Some(next);
        }
        Ok(seen)
    }

    /// The records `dir` opens with, which a 1.3.0 binary reads the same.
    fn reopened(dir: &Path, seg: u64) -> Vec<Rec> {
        let old = opens_as_1_3(dir).expect("a 1.3.0 binary opens the directory");
        let (_, _, seen) = open(dir, seg);
        assert_eq!(old, seen, "1.3.0 reads what this tree reads");
        seen
    }

    /// A log of small segments with one batch in it and its segment not half full:
    /// no next segment is being prepared, so a roll makes its segment itself, on
    /// the thread whose faults the test plans.
    fn one_batch(dir: &Path) -> SegmentLog {
        let (mut log, _, _) = open(dir, 256);
        assert_eq!(log.append(&[(DATA, &payload(1, 60))]).unwrap(), 1);
        fault::clear();
        log
    }

    /// A roll whose segment cannot be zeroed, as on a full disk, leaves no file
    /// under the segment's name and none under the spare's, and the log as it was.
    /// The same roll then works, a batch goes on in the segment the log has, and
    /// the store opens. Before, the file stayed under its name: the next roll at
    /// that place failed for good, and a small batch acknowledged in the old
    /// segment made the open refuse the directory.
    #[test]
    fn a_roll_that_cannot_make_its_segment_leaves_nothing_behind() {
        let dir = tempfile::tempdir().unwrap();
        let _faults = fault::scope();
        let mut log = one_batch(dir.path());
        fault::at(Step::Zero, 1);
        assert!(log.roll(&[(HEAD, b"head")]).is_err());
        assert_eq!(files(dir.path()), [segment_name(1)]);
        assert_eq!((log.segments().len(), log.next_lsn()), (1, 2));
        // Again at the same place.
        assert_eq!(log.roll(&[(HEAD, b"head")]).unwrap(), 2);
        assert_eq!(log.append_here(&[(DATA, &payload(2, 20))]).unwrap(), 3);
        // And one that fails with a batch after it in the segment the log has.
        fault::at(Step::Zero, 1);
        assert!(log.roll(&[(HEAD, b"head")]).is_err());
        assert_eq!(log.append(&[(DATA, &payload(3, 20))]).unwrap(), 4);
        assert_eq!(
            files(dir.path()),
            [segment_name(1), segment_name(2)],
            "a file under the name of the roll that failed"
        );
        drop(log);
        let seen = reopened(dir.path(), 256);
        assert_eq!(kinds(&seen), [DATA, HEAD, DATA, DATA]);
    }

    /// A head that cannot be written, cannot be flushed, or is cut short, or a
    /// segment that cannot be given its name: the segment never has its name, and
    /// the log stays in the segment it had. The
    /// next batch goes there, behind a whole head or in the first segment, and the
    /// next roll writes its head whole. Before, the segment was the active one
    /// already when its head was written: the next batch began it without a head.
    #[test]
    fn a_head_that_fails_leaves_the_log_in_the_segment_it_had() {
        for fails in 0..4 {
            let dir = tempfile::tempdir().unwrap();
            let _faults = fault::scope();
            let mut log = one_batch(dir.path());
            let head: [(u8, &[u8]); 2] = [(HEAD, b"head"), (HEAD, b"more")];
            match fails {
                0 => fault::at(Step::Write, 1),
                // The first flush is of the zeroed file, the second of the head.
                1 => fault::at(Step::Flush, 2),
                2 => fault::at(Step::Name, 1),
                _ => fault::cut_write(25),
            }
            assert!(log.roll(&head).is_err(), "{fails}");
            assert_eq!(files(dir.path()), [segment_name(1)], "{fails}");
            assert_eq!((log.segments().len(), log.next_lsn()), (1, 2), "{fails}");
            assert_eq!(log.append(&[(DATA, &payload(2, 20))]).unwrap(), 2);
            assert_eq!(log.roll(&head).unwrap(), 3);
            assert_eq!(log.append_here(&[(DATA, &payload(3, 20))]).unwrap(), 5);
            drop(log);
            let seen = reopened(dir.path(), 256);
            assert_eq!(kinds(&seen), [DATA, DATA, HEAD, HEAD, DATA], "{fails}");
        }
    }

    /// The directory's flush fails after a segment got its name. Whether the name
    /// outlives a crash is then not known, so the log takes no more writes: one
    /// acknowledged in the new segment could be gone with its file, and one in the
    /// old segment could stand beside a file that comes back. Opened again, the
    /// log holds what it acknowledged and writes.
    #[test]
    fn a_directory_that_cannot_be_flushed_closes_the_log_to_writes() {
        let dir = tempfile::tempdir().unwrap();
        let _faults = fault::scope();
        let mut log = one_batch(dir.path());
        fault::at(Step::Dir, 1);
        assert!(log.roll(&[(HEAD, b"head")]).is_err());
        fault::clear();
        let closed = |r: Result<Lsn, LogError>| matches!(r, Err(LogError::Closed(_)));
        assert!(closed(log.append(&[(DATA, b"late")])));
        assert!(closed(log.append_here(&[(DATA, b"late")])));
        assert!(closed(log.roll(&[])));
        assert!(matches!(log.drop_before(2), Err(LogError::Closed(_))));
        drop(log);
        let seen = reopened(dir.path(), 256);
        assert_eq!(kinds(&seen), [DATA, HEAD]);
        let (mut log, _, _) = open(dir.path(), 256);
        assert_eq!(log.append(&[(DATA, b"next")]).unwrap(), 3);
    }

    /// A batch whose flush fails is whole in the file. A shorter batch written
    /// over its start would leave its other records where the next ones are due,
    /// with the numbers that are due, and an open would read them back though they
    /// were refused. They are cleared before anything else is written.
    #[test]
    fn a_batch_that_was_refused_is_not_read_back_behind_a_shorter_one() {
        let dir = tempfile::tempdir().unwrap();
        let _faults = fault::scope();
        let mut log = one_batch(dir.path());
        let p = payload(7, 20);
        fault::at(Step::Flush, 1);
        assert!(log
            .append(&[(DATA, &p), (DATA, &p), (DATA, &p), (DATA, &p)])
            .is_err());
        assert_eq!(log.append(&[(DATA, &payload(8, 20))]).unwrap(), 2);
        drop(log);
        let seen = reopened(dir.path(), 256);
        assert_eq!(seen.len(), 2, "{seen:?}");
        assert_eq!(seen[1].2, payload(8, 20));
    }

    /// A batch that was refused is cleared from its segment at once, not only
    /// before the next write: a log that is opened again does not read it back.
    #[test]
    fn a_batch_that_was_refused_is_cleared_at_once() {
        let dir = tempfile::tempdir().unwrap();
        let _faults = fault::scope();
        let mut log = one_batch(dir.path());
        fault::at(Step::Flush, 1);
        assert!(log.append(&[(DATA, &payload(2, 40))]).is_err());
        drop(log);
        assert_eq!(reopened(dir.path(), 256).len(), 1);
    }

    /// A batch that is refused, cut short or whole, and then a roll: the segment
    /// that stops being the last must end in zeros, or the open takes what stands
    /// there for corruption, or reads a whole refused batch and then finds the
    /// next segment begin below it. Here the clearing right after the failure
    /// fails as well, and the roll does it.
    #[test]
    fn a_roll_clears_what_a_refused_batch_left_in_the_segment_it_leaves() {
        for whole in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let _faults = fault::scope();
            let mut log = one_batch(dir.path());
            if whole {
                fault::at(Step::Flush, 1);
            } else {
                fault::cut_write(30);
            }
            fault::at(Step::Zero, 1);
            assert!(log
                .append(&[(DATA, &payload(2, 40)), (DATA, &payload(3, 40))])
                .is_err());
            assert_eq!(log.roll(&[(HEAD, b"head")]).unwrap(), 2, "{whole}");
            assert_eq!(log.append_here(&[(DATA, &payload(4, 40))]).unwrap(), 3);
            drop(log);
            let seen = reopened(dir.path(), 256);
            assert_eq!(kinds(&seen), [DATA, HEAD, DATA], "{whole}");
        }
    }

    /// While what a refused batch left cannot be cleared, every write is refused
    /// and nothing is put down, and no segment is begun: the one the log would
    /// leave is not clean. When it can be cleared, the log goes on.
    #[test]
    fn writes_wait_while_a_refused_batch_cannot_be_cleared() {
        let dir = tempfile::tempdir().unwrap();
        let _faults = fault::scope();
        let mut log = one_batch(dir.path());
        let path = log.segments()[0].path.clone();
        fault::at(Step::Flush, 1);
        // The clearing: right after the failure, before the next batch, and
        // before the roll.
        for nth in 1..=3 {
            fault::at(Step::Zero, nth);
        }
        assert!(log
            .append(&[(DATA, &payload(2, 40)), (DATA, &payload(3, 40))])
            .is_err());
        let before = std::fs::read(&path).unwrap();
        assert!(log.append(&[(DATA, &payload(4, 10))]).is_err());
        assert!(log.roll(&[(HEAD, b"head")]).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), before, "written to");
        assert_eq!(files(dir.path()), [segment_name(1)], "a segment was begun");
        assert_eq!((log.segments().len(), log.next_lsn()), (1, 2));
        assert_eq!(
            fault::fired(),
            [Step::Flush, Step::Zero, Step::Zero, Step::Zero]
        );
        assert_eq!(log.roll(&[(HEAD, b"head")]).unwrap(), 2);
        assert_eq!(log.append_here(&[(DATA, &payload(4, 10))]).unwrap(), 3);
        drop(log);
        let seen = reopened(dir.path(), 256);
        assert_eq!(kinds(&seen), [DATA, HEAD, DATA]);
    }

    /// The clearing writes its zeros again every time it is tried. A flush that
    /// failed may have left nothing to flush, and one that then succeeds would
    /// prove nothing: so a clearing whose flush failed is not done, and the next
    /// one starts with the zeros.
    #[test]
    fn a_clearing_whose_flush_failed_is_done_again_from_the_zeros() {
        let dir = tempfile::tempdir().unwrap();
        let _faults = fault::scope();
        let mut log = one_batch(dir.path());
        // The batch's flush, then the flush of the clearing right after it.
        fault::at(Step::Flush, 1);
        fault::at(Step::Flush, 2);
        // The zeros of the next clearing: were it only a flush, there were none.
        fault::at(Step::Zero, 2);
        assert!(log.append(&[(DATA, &payload(2, 40))]).is_err());
        assert_eq!(
            fault::fired(),
            [Step::Flush, Step::Flush],
            "no flush of the zeros"
        );
        assert!(log.append(&[(DATA, &payload(3, 10))]).is_err());
        assert_eq!(fault::fired(), [Step::Flush, Step::Flush, Step::Zero]);
        assert_eq!(log.append(&[(DATA, &payload(3, 10))]).unwrap(), 2);
        drop(log);
        let seen = reopened(dir.path(), 256);
        assert_eq!(seen.len(), 2, "{seen:?}");
        assert_eq!(seen[1].2, payload(3, 10));
    }

    /// A disk without room for a whole segment gets a small one, and the log goes
    /// on. A segment that cannot be made for another reason is not tried smaller.
    #[test]
    fn a_disk_without_room_for_a_whole_segment_gets_a_small_one() {
        let dir = tempfile::tempdir().unwrap();
        let _faults = fault::scope();
        let mib = FIRST_SEGMENT_BYTES;
        let (mut log, _, _) = open(dir.path(), 4 * mib);
        fault::clear();
        fault::no_spare();
        let p = payload(1, 64 << 10);
        let mut last = 0;
        while !log.would_roll(SegmentLog::encoded_len(&[(DATA, &p)])) {
            last = log.append(&[(DATA, &p)]).unwrap();
        }
        // Not a disk without room: the roll fails, and nothing is tried smaller.
        fault::at(Step::Flush, 1);
        assert!(log.roll(&[(HEAD, b"head")]).is_err());
        assert_eq!(fault::fired(), [Step::Flush]);
        // No room for two mebibytes behind the head: one is made instead.
        fault::at(Step::Zero, 1);
        assert_eq!(log.roll(&[(HEAD, b"head")]).unwrap(), last + 1);
        assert_eq!(fault::fired(), [Step::Flush, Step::Zero]);
        let head = SegmentLog::encoded_len(&[(HEAD, b"head")]);
        assert_eq!(len(&log.segments()[1].path), mib + head);
        assert_eq!(log.append_here(&[(DATA, &p)]).unwrap(), last + 2);
        drop(log);
        assert_eq!(reopened(dir.path(), 4 * mib).len() as u64, last + 2);
    }

    /// A disk without room for a whole segment is not asked for one again at every
    /// roll. The log stays at the first size until a drop has given room back, and
    /// then grows again. Asked every time, the zeroing would fill the disk for a
    /// moment at every roll, for every store on it.
    #[test]
    fn a_log_on_a_full_disk_stays_at_small_segments_until_room_is_given_back() {
        let dir = tempfile::tempdir().unwrap();
        let _faults = fault::scope();
        let mib = FIRST_SEGMENT_BYTES;
        let (mut log, _, _) = open(dir.path(), 8 * mib);
        fault::clear();
        fault::no_spare();
        let p = payload(1, 64 << 10);
        let head: [(u8, &[u8]); 1] = [(HEAD, b"head")];
        let fill = |log: &mut SegmentLog| {
            log.append_here(&[(DATA, &p)]).unwrap();
            while !log.would_roll(SegmentLog::encoded_len(&[(DATA, &p)])) {
                log.append(&[(DATA, &p)]).unwrap();
            }
        };
        fill(&mut log);
        // No room for two mebibytes behind the head: one is made.
        fault::at(Step::Zero, 1);
        log.roll(&head).unwrap();
        // Two more rolls: as small, with nothing larger tried.
        for _ in 0..2 {
            fill(&mut log);
            log.roll(&head).unwrap();
        }
        let small = mib + SegmentLog::encoded_len(&head);
        let sizes: Vec<u64> = log.segments().iter().map(|s| len(&s.path)).collect();
        assert_eq!(sizes, [mib, small, small, small]);
        assert_eq!(
            fault::fired(),
            [Step::Zero],
            "a larger segment was tried again"
        );
        // A drop gives room back, and the log grows again.
        let cut = log.segments()[1].first;
        assert_eq!(log.drop_before(cut).unwrap(), 1);
        fill(&mut log);
        log.roll(&head).unwrap();
        let last = log.segments().last().map(|s| len(&s.path));
        assert_eq!(last, Some(2 * mib + SegmentLog::encoded_len(&head)));
    }

    /// The disk fills while the next segment is being prepared in the background.
    /// The roll makes a small one at once, and does not try a whole one again on
    /// the write path first: that attempt would fill the disk a second time.
    #[test]
    fn a_disk_that_fills_under_the_prepared_segment_gets_a_small_one_at_once() {
        let dir = tempfile::tempdir().unwrap();
        let _faults = fault::scope();
        let mib = FIRST_SEGMENT_BYTES;
        let (mut log, _, _) = open(dir.path(), 8 * mib);
        fault::clear();
        fault::spare_full();
        let p = payload(1, 64 << 10);
        while !log.would_roll(SegmentLog::encoded_len(&[(DATA, &p)])) {
            log.append(&[(DATA, &p)]).unwrap();
        }
        let head: [(u8, &[u8]); 1] = [(HEAD, b"head")];
        log.roll(&head).unwrap();
        let small = mib + SegmentLog::encoded_len(&head);
        assert_eq!(len(&log.segments()[1].path), small, "a whole one was tried");
        assert_eq!(fault::fired(), [], "no step of this thread was failed");
        // And the next one is as small, prepared ahead at that size.
        log.append_here(&[(DATA, &p)]).unwrap();
        while !log.would_roll(SegmentLog::encoded_len(&[(DATA, &p)])) {
            log.append(&[(DATA, &p)]).unwrap();
        }
        log.roll(&head).unwrap();
        assert_eq!(len(&log.segments()[2].path), small);
    }

    /// A new log whose first segment cannot be made, flushed or named has no
    /// segment under a name: the open fails, and the next one makes it.
    #[test]
    fn a_first_segment_that_cannot_be_made_is_not_named() {
        for step in [Step::Zero, Step::Flush, Step::Name] {
            let dir = tempfile::tempdir().unwrap();
            let _faults = fault::scope();
            fault::at(step, 1);
            let opened = SegmentLog::open(dir.path(), 256, |_, _, _| Ok(()));
            assert!(opened.is_err(), "{step:?}");
            let named: Vec<String> = files(dir.path())
                .into_iter()
                .filter(|name| parse_segment_name(name).is_some())
                .collect();
            assert!(named.is_empty(), "{step:?}: {named:?}");
            fault::clear();
            let (mut log, _, _) = open(dir.path(), 256);
            assert_eq!(log.append(&[(DATA, b"first")]).unwrap(), 1, "{step:?}");
        }
    }

    /// A batch larger than what is left of its segment makes the file longer. Cut
    /// short, as on a disk that fills, it would keep the room it took on that
    /// disk. The file gets its length back, and the log goes on.
    #[test]
    fn a_batch_cut_short_past_the_end_of_its_segment_gives_the_room_back() {
        let dir = tempfile::tempdir().unwrap();
        let _faults = fault::scope();
        let mut log = one_batch(dir.path());
        assert_eq!(log.roll(&[(HEAD, b"head")]).unwrap(), 2);
        let path = log.segments()[1].path.clone();
        let size = len(&path);
        fault::cut_write(400);
        assert!(log.append_here(&[(DATA, &payload(5, 600))]).is_err());
        assert_eq!(len(&path), size, "the room the refused batch took");
        assert_eq!(log.append_here(&[(DATA, &payload(6, 20))]).unwrap(), 3);
        assert_eq!(log.roll(&[(HEAD, b"head")]).unwrap(), 4);
        drop(log);
        let seen = reopened(dir.path(), 256);
        assert_eq!(kinds(&seen), [DATA, HEAD, DATA, HEAD]);
    }

    /// A segment that cannot be removed stays listed, and so does every segment
    /// after it. Forgotten, as it was, its file stayed behind, and once a later
    /// drop took the segments after it the directory had a gap, which the open
    /// refuses.
    #[test]
    fn a_segment_that_cannot_be_removed_is_not_forgotten() {
        let dir = tempfile::tempdir().unwrap();
        let _faults = fault::scope();
        let (mut log, _, _) = open(dir.path(), 256);
        let mut lsn = 0;
        while log.segments().len() < 4 {
            lsn = log.append(&[(DATA, &payload(lsn, 60))]).unwrap();
        }
        let firsts: Vec<Lsn> = log.segments().iter().map(|s| s.first).collect();
        fault::clear();
        fault::at(Step::Unlink, 2);
        assert!(log.drop_before(firsts[2]).is_err());
        let listed: Vec<Lsn> = log.segments().iter().map(|s| s.first).collect();
        assert_eq!(listed, firsts[1..]);
        while log.segments().len() < 5 {
            lsn = log.append(&[(DATA, &payload(lsn, 60))]).unwrap();
        }
        assert_eq!(log.drop_before(firsts[3]).unwrap(), 2);
        let oldest = log.segments()[0].first;
        drop(log);
        let seen = reopened(dir.path(), 256);
        assert_eq!(seen.first().map(|r| r.0), Some(oldest));
        assert_eq!(seen.last().map(|r| r.0), Some(lsn));
    }

    /// The directory's flush after files were removed fails: the log is closed to
    /// writes, as after a name that could not be flushed.
    #[test]
    fn a_drop_whose_directory_cannot_be_flushed_closes_the_log_to_writes() {
        let dir = tempfile::tempdir().unwrap();
        let _faults = fault::scope();
        let (mut log, _, _) = open(dir.path(), 256);
        let mut lsn = 0;
        while log.segments().len() < 3 {
            lsn = log.append(&[(DATA, &payload(lsn, 60))]).unwrap();
        }
        let cut = log.segments()[1].first;
        fault::clear();
        fault::at(Step::Dir, 1);
        assert!(log.drop_before(cut).is_err());
        assert!(matches!(
            log.append(&[(DATA, b"late")]),
            Err(LogError::Closed(_))
        ));
        drop(log);
        fault::clear();
        let seen = reopened(dir.path(), 256);
        assert_eq!(seen.last().map(|r| r.0), Some(lsn));
    }

    /// A roll from a segment that holds nothing takes that segment's place: one
    /// segment of the name, with the head.
    #[test]
    fn a_roll_from_an_empty_segment_takes_its_place() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, _, _) = open(dir.path(), 256);
        assert_eq!(log.roll(&[(HEAD, b"head")]).unwrap(), 1);
        assert_eq!(log.segments().len(), 1);
        assert_eq!(log.append_here(&[(DATA, b"first")]).unwrap(), 2);
        assert_eq!(files(dir.path()), [segment_name(1)]);
        drop(log);
        assert_eq!(kinds(&reopened(dir.path(), 256)), [HEAD, DATA]);
    }

    /// A segment that holds its head and nothing else is not rolled from. A batch
    /// larger than a segment's room, tried again after a failure, would begin a
    /// segment with a head for every time it was tried.
    #[test]
    fn a_segment_that_holds_only_its_head_is_not_rolled_from() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, _, _) = open(dir.path(), 256);
        log.append(&[(DATA, &payload(1, 60))]).unwrap();
        assert!(log.would_roll(10_000));
        log.roll(&[(HEAD, b"head")]).unwrap();
        assert!(!log.would_roll(10_000), "rolled from its head alone");
        log.append_here(&[(DATA, b"one")]).unwrap();
        assert!(log.would_roll(10_000));
    }

    /// An open flushes the active segment and the directory before it returns,
    /// also when it found nothing to repair. A record can have been read back from
    /// memory alone, of a process that was killed between a write and its flush,
    /// and what is built on it would be gone with it at a power cut.
    #[test]
    fn an_open_flushes_what_it_read_back() {
        let dir = tempfile::tempdir().unwrap();
        let _faults = fault::scope();
        drop(one_batch(dir.path()));
        for step in [Step::Flush, Step::Dir] {
            fault::clear();
            fault::at(step, 1);
            let opened = SegmentLog::open(dir.path(), 256, |_, _, _| Ok(()));
            assert!(opened.is_err(), "no {step:?} at an open");
        }
        fault::clear();
        assert_eq!(reopened(dir.path(), 256).len(), 1);
    }

    /// The segment before an empty last one becomes the active segment, and it is
    /// its tail that the open clears. Bytes of a batch that was never
    /// acknowledged, behind a gap of zeros, would be read back once later batches
    /// had filled the gap.
    #[test]
    fn the_tail_of_the_segment_before_an_empty_last_one_is_cleared() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, _, _) = open(dir.path(), 256);
        log.append(&[(DATA, &payload(1, 40))]).unwrap();
        let path = log.segments()[0].path.clone();
        let end = log.segments()[0].bytes;
        drop(log);
        // A batch's later part, without its start: behind a header of zeros.
        corrupt(&path, end + 40);
        // And a roll that got as far as its file.
        let stray = dir.path().join(segment_name(2));
        File::create(&stray).unwrap().set_len(256).unwrap();
        let (_, rec, seen) = open(dir.path(), 256);
        assert_eq!((rec.empty_segments_removed, seen.len()), (1, 1));
        assert!(rec.torn_bytes > 0, "the tail was not looked at");
        let bytes = std::fs::read(&path).unwrap();
        let tail = &bytes[usize::try_from(end).unwrap()..];
        assert!(tail.iter().all(|b| *b == 0), "the tail was not cleared");
    }

    /// After an open the log has seen no head. Told how long the next one is, it
    /// prepares the next segment with room for it, and the roll takes that
    /// segment: untold, the prepared one is too small for a long head, and the
    /// first roll after every start zeroes a whole segment on the write path.
    #[test]
    fn a_log_told_its_head_prepares_the_next_segment_for_it() {
        let dir = tempfile::tempdir().unwrap();
        let seg = 16 << 10;
        let (mut log, _, _) = open(dir.path(), seg);
        log.append(&[(DATA, &payload(1, 100))]).unwrap();
        drop(log);
        let (mut log, _, _) = open(dir.path(), seg);
        let told = 12 << 10;
        log.expect_head(told);
        // Past half full, which starts the next segment.
        log.append(&[(DATA, &payload(2, 9 << 10))]).unwrap();
        // A head a little shorter than was told: a segment made at the roll would
        // be as much shorter, and the prepared one is not.
        let head = payload(3, (11 << 10) - HEADER_BYTES);
        log.roll(&[(HEAD, &head)]).unwrap();
        assert_eq!(
            len(&log.segments()[1].path),
            seg + told,
            "the prepared segment was not taken"
        );
    }

    /// Batches, rolls with a head and drops, as the replica log makes them, going
    /// on after a failure as a broker does. Gives what was acknowledged.
    fn script(log: &mut SegmentLog) -> Vec<(Lsn, Vec<u8>)> {
        let head: [(u8, &[u8]); 2] = [(HEAD, b"head"), (HEAD, b"more")];
        let mut acked = Vec::new();
        for i in 0..16_u64 {
            let size = [40, 90, 20, 300, 60, 10, 120][usize::try_from(i % 7).unwrap()];
            let p = payload(i, size);
            let batch: Vec<(u8, &[u8])> = if i % 3 == 0 {
                vec![(DATA, &p), (DATA, &p)]
            } else {
                vec![(DATA, &p)]
            };
            let stored = if log.would_roll(SegmentLog::encoded_len(&batch)) {
                log.roll(&head).and_then(|_| log.append_here(&batch))
            } else {
                log.append(&batch)
            };
            if let Ok(last) = stored {
                let count = batch.len() as u64;
                acked.extend((0..count).map(|n| (last + 1 - count + n, p.clone())));
            }
            if i % 5 == 4 {
                let cut = log.segments().last().map_or(1, |s| s.first);
                let _ = log.drop_before(cut);
            }
        }
        acked
    }

    /// Every step that the script comes to on the writer's thread fails once,
    /// each in a run of its own, and the script goes on after it; once with the
    /// next segment prepared ahead and once with every segment made at its roll.
    /// Whichever step it was: the log went on, with at most the one batch refused,
    /// unless it was the directory's flush; the directory opens, by this tree's
    /// rules and by 1.3.0's; every batch that was acknowledged and not dropped
    /// since is read back, and none that was refused; and every segment after the
    /// log's first begins with a head.
    ///
    /// Not among them: a step of the clearing after a failed batch, which exists
    /// only behind another fault; a step of an open; the zeroing on the
    /// background thread; a write cut short. Each has a test of its own but the
    /// background thread, whose failure the roll takes as no segment prepared.
    #[test]
    fn whichever_step_fails_the_log_opens_with_what_it_acknowledged() {
        let _faults = fault::scope();
        for prepared in [true, false] {
            let begin = |dir: &Path| {
                let (log, _, _) = open(dir, 256);
                fault::clear();
                if !prepared {
                    fault::no_spare();
                }
                log
            };
            let steps = {
                let dir = tempfile::tempdir().unwrap();
                let mut log = begin(dir.path());
                let acked = script(&mut log);
                assert_eq!(acked.len(), 22, "every batch of the script, unfaulted");
                fault::steps()
            };
            assert!(steps > 60, "the script has {steps} steps");
            for n in 1..=steps {
                let at = format!("step {n}, prepared ahead: {prepared}");
                let dir = tempfile::tempdir().unwrap();
                let mut log = begin(dir.path());
                fault::nth(n);
                let mut acked = script(&mut log);
                let fired = fault::fired();
                fault::clear();
                // The log went on: one batch of at most two records was refused,
                // and none where only a removal failed.
                match fired.as_slice() {
                    [Step::Dir] => {}
                    [Step::Unlink] | [] => assert_eq!(acked.len(), 22, "{at}"),
                    [_] => assert!(acked.len() >= 20, "{at}: {fired:?}, {}", acked.len()),
                    more => panic!("{at}: one fault was planned, {more:?} fired"),
                }
                let oldest = log.segments()[0].first;
                acked.retain(|(lsn, _)| *lsn >= oldest);
                drop(log);
                let old = opens_as_1_3(dir.path())
                    .unwrap_or_else(|why| panic!("{at}: 1.3.0 refuses the directory: {why}"));
                let mut seen = Vec::new();
                let opened = SegmentLog::open(dir.path(), 256, |l, k, p| {
                    seen.push((l, k, p.to_vec()));
                    Ok(())
                });
                let (log, _) = opened.unwrap_or_else(|why| panic!("{at}: {why}"));
                assert_eq!(old, seen, "{at}: 1.3.0 reads something else");
                let data: Vec<(Lsn, Vec<u8>)> = seen
                    .iter()
                    .filter(|r| r.1 == DATA)
                    .map(|r| (r.0, r.2.clone()))
                    .collect();
                assert_eq!(data, acked, "{at}");
                for seg in log.segments().iter().filter(|s| s.first > 1) {
                    let begins = seen.iter().find(|r| r.0 == seg.first).map(|r| r.1);
                    assert!(
                        begins.is_none_or(|kind| kind == HEAD),
                        "{at}: the segment at {} begins with a record of kind {begins:?}",
                        seg.first
                    );
                }
            }
        }
    }

    fn zero(path: &Path, at: u64, len: u64) {
        use std::io::Write;
        let mut f = OpenOptions::new().write(true).open(path).unwrap();
        f.seek(SeekFrom::Start(at)).unwrap();
        f.write_all(&vec![0u8; usize::try_from(len).unwrap()])
            .unwrap();
    }

    fn corrupt(path: &Path, at: u64) {
        use std::io::Write;
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .unwrap();
        f.seek(SeekFrom::Start(at)).unwrap();
        let mut b = [0u8; 1];
        f.read_exact(&mut b).unwrap();
        f.seek(SeekFrom::Start(at)).unwrap();
        f.write_all(&[b[0] ^ 0xff]).unwrap();
    }
}
