//! Hashing pieces while they are received, so a completed piece doesn't have to be
//! read back from disk to be checked.
//!
//! Each in-flight piece may hold a SHA-1 state and the next piece-relative offset
//! it expects. A chunk written at exactly that offset is fed into the state straight
//! from the receive buffer. Anything else (a chunk out of order, a duplicate, a steal,
//! the owning peer dying, pausing) drops the state, and that piece falls back to
//! reading itself back from disk with `FileOps::check_piece`.
//!
//! Invariant: a state that reached `next_offset == piece_len` was fed every byte of
//! the piece in order, from the same buffers that were written to disk, with no other
//! write to the piece in between (every write to an in-flight piece goes through
//! [`PieceHashStates::on_chunk_written`]). So its digest is the digest of what is on
//! disk, except for BEP 47 padding files, which are never written: a peer that sent
//! non-zero padding gives a mismatch here, and the caller re-checks from disk before
//! rejecting the piece.

use std::sync::atomic::{AtomicU64, Ordering};

use librqbit_core::lengths::ValidPieceIndex;
use parking_lot::Mutex;
use sha1w::{ISha1, Sha1};
use tracing::{debug, trace};

use crate::file_ops::FileOps;

struct InProgress {
    hash: Sha1,
    next_offset: u32,
}

// SAFETY: with the `sha1-crypto-hash` backend `Sha1` wraps a pointer to a CommonCrypto
// (macOS) or OpenSSL digest context, which makes it `!Send`. Those contexts are plain
// heap state with no thread affinity: moving one to another thread is fine as long as
// it's never used from two threads at once. An `InProgress` only lives inside a
// `Mutex` in `PieceHashStates`, so it is only ever touched by the thread holding that lock.
unsafe impl Send for InProgress {}

/// Per-piece incremental SHA-1 states, plus hit and fallback counters.
///
/// Each piece has its own mutex, so feeding a chunk takes no torrent-wide lock.
pub(crate) struct PieceHashStates {
    states: Vec<Mutex<Option<Box<InProgress>>>>,
    counters: PieceHashCounters,
}

#[derive(Default)]
pub(crate) struct PieceHashCounters {
    /// Pieces verified from the hash held in memory, without reading them back.
    hits: AtomicU64,
    /// Pieces whose in-memory hash was missing (out of order, stolen, ...), checked
    /// by reading them back from disk.
    fallbacks: AtomicU64,
    /// Pieces whose complete in-memory hash didn't match, re-checked from disk.
    memory_mismatches: AtomicU64,
}

/// A snapshot of [`PieceHashCounters`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct PieceHashStats {
    pub hits: u64,
    pub fallbacks: u64,
    pub memory_mismatches: u64,
}

/// What the caller should do with a piece whose last chunk was just written.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum PieceDigest {
    /// The whole piece was hashed in order: this is its SHA-1.
    Complete([u8; 20]),
    /// No usable state: check the piece from disk.
    Missing,
}

impl PieceHashStates {
    pub fn new(total_pieces: u32) -> Self {
        Self {
            states: (0..total_pieces).map(|_| Mutex::new(None)).collect(),
            counters: Default::default(),
        }
    }

    fn slot(&self, piece: ValidPieceIndex) -> Option<&Mutex<Option<Box<InProgress>>>> {
        self.states.get(piece.get_usize())
    }

    /// Feed a chunk that was just written at `offset` within `piece`.
    ///
    /// `data` is the chunk's bytes, possibly split in two (the receive buffer is a ring).
    /// The caller must make sure nobody else can write this piece concurrently
    /// (it holds the piece's per-piece read lock and owns the piece).
    pub fn on_chunk_written(&self, piece: ValidPieceIndex, offset: u32, data: (&[u8], &[u8])) {
        let Some(slot) = self.slot(piece) else {
            return;
        };
        let mut g = slot.lock();
        let Ok(len) = u32::try_from(data.0.len() + data.1.len()) else {
            // Can't happen for a 16 KiB chunk; just don't use the state.
            *g = None;
            return;
        };
        if offset == 0 {
            // A piece always starts over at offset 0 (e.g. after it was requeued), so
            // any older state is stale.
            let mut hash = Sha1::new();
            hash.update(data.0);
            hash.update(data.1);
            *g = Some(Box::new(InProgress {
                hash,
                next_offset: len,
            }));
            return;
        }
        match g.as_mut() {
            Some(s) if s.next_offset == offset => {
                s.hash.update(data.0);
                s.hash.update(data.1);
                s.next_offset += len;
            }
            Some(_) => *g = None,
            None => {}
        }
    }

    /// Drop the state of a piece: it will be checked from disk when it completes.
    pub fn invalidate(&self, piece: ValidPieceIndex) {
        if let Some(slot) = self.slot(piece) {
            slot.lock().take();
        }
    }

    /// Take the state of a piece whose last chunk was written, and count the outcome.
    pub fn take_digest(&self, piece: ValidPieceIndex, piece_len: u32) -> PieceDigest {
        let state = self.slot(piece).and_then(|s| s.lock().take());
        match state {
            Some(s) if s.next_offset == piece_len => PieceDigest::Complete(s.hash.finish()),
            _ => {
                self.counters.fallbacks.fetch_add(1, Ordering::Relaxed);
                PieceDigest::Missing
            }
        }
    }

    /// Check a piece whose last chunk was just written.
    ///
    /// Uses the hash computed while the chunks arrived when there is one. If that
    /// doesn't match, or there is none, the piece is read back from disk with
    /// `check_piece`, so a bug in the in-memory path costs a re-read, never a good
    /// piece thrown away.
    pub fn verify_completed(
        &self,
        fo: &FileOps<'_>,
        piece: ValidPieceIndex,
    ) -> anyhow::Result<bool> {
        if cfg!(feature = "_disable_disk_write_net_benchmark") {
            return fo.check_piece(piece);
        }
        match self.take_digest(piece, fo.piece_length(piece)) {
            PieceDigest::Complete(hash) => {
                if fo.compare_hash(piece, hash)? {
                    self.on_memory_match();
                    trace!(%piece, "in-memory hash matches");
                    Ok(true)
                } else {
                    self.on_memory_mismatch();
                    debug!(%piece, "in-memory hash does not match, re-checking from disk");
                    fo.check_piece(piece)
                }
            }
            PieceDigest::Missing => fo.check_piece(piece),
        }
    }

    /// Record that a complete in-memory hash matched.
    pub fn on_memory_match(&self) {
        self.counters.hits.fetch_add(1, Ordering::Relaxed);
    }

    /// Record that a complete in-memory hash didn't match (the piece is then
    /// re-checked from disk).
    pub fn on_memory_mismatch(&self) {
        self.counters
            .memory_mismatches
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn stats(&self) -> PieceHashStats {
        PieceHashStats {
            hits: self.counters.hits.load(Ordering::Relaxed),
            fallbacks: self.counters.fallbacks.load(Ordering::Relaxed),
            memory_mismatches: self.counters.memory_mismatches.load(Ordering::Relaxed),
        }
    }

    /// Log the counters at debug level every `every` checked pieces.
    pub fn maybe_log(&self, every: u64) {
        let s = self.stats();
        let total = s.hits + s.fallbacks + s.memory_mismatches;
        if every > 0 && total.is_multiple_of(every) {
            self.log();
        }
    }

    pub fn log(&self) {
        let s = self.stats();
        let total = s.hits + s.fallbacks + s.memory_mismatches;
        if total == 0 {
            return;
        }
        debug!(
            hits = s.hits,
            fallbacks = s.fallbacks,
            memory_mismatches = s.memory_mismatches,
            hit_rate_percent = s.hits * 100 / total,
            "incremental piece hashing"
        );
    }
}

#[cfg(test)]
#[allow(clippy::cast_possible_truncation)]
mod tests {
    use librqbit_core::lengths::Lengths;

    use super::*;

    const CHUNK: usize = 16384;
    const PIECE_LEN: u32 = (CHUNK * 4) as u32;

    fn piece(i: u32) -> ValidPieceIndex {
        Lengths::new(PIECE_LEN as u64 * 4, PIECE_LEN)
            .unwrap()
            .validate_piece_index(i)
            .unwrap()
    }

    fn data() -> Vec<u8> {
        (0..PIECE_LEN as usize)
            .map(|i| (i * 31 % 251) as u8)
            .collect()
    }

    fn sha1(b: &[u8]) -> [u8; 20] {
        let mut h = Sha1::new();
        h.update(b);
        h.finish()
    }

    fn feed(s: &PieceHashStates, p: ValidPieceIndex, d: &[u8], chunk: usize) {
        let c = &d[chunk * CHUNK..(chunk + 1) * CHUNK];
        // Split the chunk unevenly, as a ring buffer would.
        let (a, b) = c.split_at(chunk * 1000 % CHUNK);
        s.on_chunk_written(p, (chunk * CHUNK) as u32, (a, b));
    }

    #[test]
    fn in_order_is_a_hit() {
        let s = PieceHashStates::new(4);
        let d = data();
        for c in 0..4 {
            feed(&s, piece(1), &d, c);
        }
        assert_eq!(
            s.take_digest(piece(1), PIECE_LEN),
            PieceDigest::Complete(sha1(&d))
        );
        s.on_memory_match();
        assert_eq!(
            s.stats(),
            PieceHashStats {
                hits: 1,
                ..Default::default()
            }
        );
        // The state is consumed.
        assert_eq!(s.take_digest(piece(1), PIECE_LEN), PieceDigest::Missing);
    }

    #[test]
    fn out_of_order_falls_back() {
        let s = PieceHashStates::new(4);
        let d = data();
        for c in [0, 2, 1, 3] {
            feed(&s, piece(0), &d, c);
        }
        assert_eq!(s.take_digest(piece(0), PIECE_LEN), PieceDigest::Missing);
        assert_eq!(s.stats().fallbacks, 1);
    }

    #[test]
    fn duplicate_chunk_falls_back() {
        let s = PieceHashStates::new(4);
        let d = data();
        for c in [0, 1, 1, 2, 3] {
            feed(&s, piece(0), &d, c);
        }
        assert_eq!(s.take_digest(piece(0), PIECE_LEN), PieceDigest::Missing);
    }

    #[test]
    fn invalidate_falls_back() {
        let s = PieceHashStates::new(4);
        let d = data();
        feed(&s, piece(0), &d, 0);
        feed(&s, piece(0), &d, 1);
        s.invalidate(piece(0));
        feed(&s, piece(0), &d, 2);
        feed(&s, piece(0), &d, 3);
        assert_eq!(s.take_digest(piece(0), PIECE_LEN), PieceDigest::Missing);
    }

    #[test]
    fn restart_at_offset_zero() {
        let s = PieceHashStates::new(4);
        let d = data();
        // A partial attempt, then the piece is requeued and downloaded again.
        feed(&s, piece(0), &d, 0);
        feed(&s, piece(0), &d, 1);
        for c in 0..4 {
            feed(&s, piece(0), &d, c);
        }
        assert_eq!(
            s.take_digest(piece(0), PIECE_LEN),
            PieceDigest::Complete(sha1(&d))
        );
    }

    #[test]
    fn corrupted_chunk_gives_wrong_digest() {
        let s = PieceHashStates::new(4);
        let d = data();
        let mut bad = d.clone();
        bad[CHUNK * 2 + 7] ^= 1;
        for c in 0..4 {
            feed(&s, piece(0), &bad, c);
        }
        assert_ne!(
            s.take_digest(piece(0), PIECE_LEN),
            PieceDigest::Complete(sha1(&d))
        );
        s.on_memory_mismatch();
        assert_eq!(
            s.stats(),
            PieceHashStats {
                memory_mismatches: 1,
                ..Default::default()
            }
        );
    }

    #[test]
    fn pieces_are_independent() {
        let s = PieceHashStates::new(4);
        let d = data();
        for c in 0..4 {
            feed(&s, piece(0), &d, c);
            feed(&s, piece(2), &d, c);
        }
        assert!(matches!(
            s.take_digest(piece(0), PIECE_LEN),
            PieceDigest::Complete(_)
        ));
        assert!(matches!(
            s.take_digest(piece(2), PIECE_LEN),
            PieceDigest::Complete(_)
        ));
    }
}

/// The whole check path, against a torrent in memory: chunks written with
/// `FileOps::write_chunk` and fed to [`PieceHashStates`], then
/// [`PieceHashStates::verify_completed`], counting the reads it makes.
#[cfg(test)]
#[allow(clippy::cast_possible_truncation)]
mod verify_tests {
    use std::{
        net::SocketAddr,
        path::Path,
        sync::atomic::{AtomicU64, Ordering},
    };

    use bytes::Bytes;
    use librqbit_core::lengths::{ChunkInfo, ValidPieceIndex};
    use parking_lot::Mutex;
    use peer_binary_protocol::Piece;

    use super::{PieceHashStates, PieceHashStats};
    use crate::{
        CreateTorrentOptions, ManagedTorrentShared, TorrentMetadata, create_torrent,
        file_ops::FileOps, spawn_utils::BlockingSpawner, storage::TorrentStorage,
    };

    /// A single-file storage in memory that counts reads.
    struct MemStorage {
        data: Mutex<Vec<u8>>,
        preads: AtomicU64,
    }

    impl TorrentStorage for MemStorage {
        fn init(&mut self, _: &ManagedTorrentShared, _: &TorrentMetadata) -> anyhow::Result<()> {
            Ok(())
        }
        fn pread_exact(&self, _file_id: usize, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
            self.preads.fetch_add(1, Ordering::Relaxed);
            let o = offset as usize;
            buf.copy_from_slice(&self.data.lock()[o..o + buf.len()]);
            Ok(())
        }
        fn pwrite_all(&self, _file_id: usize, offset: u64, buf: &[u8]) -> anyhow::Result<()> {
            let o = offset as usize;
            self.data.lock()[o..o + buf.len()].copy_from_slice(buf);
            Ok(())
        }
        fn remove_file(&self, _: usize, _: &Path) -> anyhow::Result<()> {
            Ok(())
        }
        fn remove_directory_if_empty(&self, _: &Path) -> anyhow::Result<()> {
            Ok(())
        }
        fn ensure_file_length(&self, _: usize, _: u64) -> anyhow::Result<()> {
            Ok(())
        }
        fn take(&self) -> anyhow::Result<Box<dyn TorrentStorage>> {
            anyhow::bail!("not used")
        }
    }

    struct Fixture {
        meta: TorrentMetadata,
        /// The torrent's real content, as a peer would send it.
        content: Vec<u8>,
        storage: MemStorage,
        hashes: PieceHashStates,
    }

    const PEER: SocketAddr =
        SocketAddr::new(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), 6881);

    impl Fixture {
        async fn new(piece_length: u32, len: usize) -> Self {
            let dir = tempfile::TempDir::with_prefix("rqbit_piece_hasher").unwrap();
            let content: Vec<u8> = (0..len).map(|i| (i * 7 + i / 4093) as u8).collect();
            let path = dir.path().join("data.bin");
            std::fs::write(&path, &content).unwrap();
            let t = create_torrent(
                &path,
                CreateTorrentOptions {
                    piece_length: Some(piece_length),
                    ..Default::default()
                },
                &BlockingSpawner::new(1),
            )
            .await
            .unwrap();
            let info = t.meta.info.data.clone().validate().unwrap();
            let meta = TorrentMetadata::new(info, Bytes::new(), Bytes::new()).unwrap();
            let hashes = PieceHashStates::new(meta.lengths().total_pieces());
            Self {
                meta,
                storage: MemStorage {
                    data: Mutex::new(vec![0u8; len]),
                    preads: AtomicU64::new(0),
                },
                content,
                hashes,
            }
        }

        fn fo(&self) -> FileOps<'_> {
            FileOps::new(&self.meta.info, &self.storage, &self.meta.file_infos)
        }

        fn piece(&self, i: u32) -> ValidPieceIndex {
            self.meta.lengths().validate_piece_index(i).unwrap()
        }

        fn chunks(&self, piece: ValidPieceIndex) -> Vec<ChunkInfo> {
            self.meta.lengths().iter_chunk_infos(piece).collect()
        }

        /// Write a chunk the way `write_to_disk` does, optionally corrupting it.
        fn write(&self, c: &ChunkInfo, corrupt: bool) {
            let start = self.meta.lengths().chunk_absolute_offset(c) as usize;
            let mut bytes = self.content[start..start + c.size as usize].to_vec();
            if corrupt {
                bytes[c.size as usize / 2] ^= 0xff;
            }
            let p = Piece::from_data(c.piece_index.get(), c.offset, &bytes);
            self.fo().write_chunk(PEER, &p, c).unwrap();
            // Fed split in two, as from the receive ring buffer.
            let (a, b) = bytes.split_at(bytes.len() / 3);
            self.hashes
                .on_chunk_written(c.piece_index, c.offset, (a, b));
        }

        fn verify(&self, piece: ValidPieceIndex) -> bool {
            self.hashes.verify_completed(&self.fo(), piece).unwrap()
        }

        fn preads(&self) -> u64 {
            self.storage.preads.swap(0, Ordering::Relaxed)
        }
    }

    // 4 chunks a piece; the last piece is shorter.
    const PL: u32 = 65536;
    const LEN: usize = PL as usize * 3 + 20000;

    #[tokio::test]
    async fn in_order_needs_no_reads() {
        let f = Fixture::new(PL, LEN).await;
        for i in 0..f.meta.lengths().total_pieces() {
            let p = f.piece(i);
            for c in f.chunks(p) {
                f.write(&c, false);
            }
            assert!(f.verify(p), "piece {i}");
        }
        assert_eq!(f.preads(), 0);
        assert_eq!(
            f.hashes.stats(),
            PieceHashStats {
                hits: 4,
                ..Default::default()
            }
        );
    }

    #[tokio::test]
    async fn out_of_order_falls_back_to_disk() {
        let f = Fixture::new(PL, LEN).await;
        let p = f.piece(1);
        let mut chunks = f.chunks(p);
        chunks.swap(1, 2);
        for c in &chunks {
            f.write(c, false);
        }
        assert!(f.verify(p));
        assert_eq!(f.preads(), 1, "one read for the whole 64 KiB piece");
        assert_eq!(f.hashes.stats().fallbacks, 1);
    }

    #[tokio::test]
    async fn corrupted_in_order_is_rejected_after_a_disk_recheck() {
        let f = Fixture::new(PL, LEN).await;
        let p = f.piece(2);
        for c in f.chunks(p) {
            f.write(&c, c.chunk_index == 3);
        }
        assert!(!f.verify(p));
        assert_eq!(f.preads(), 1, "a mismatch is re-checked from disk");
        assert_eq!(f.hashes.stats().memory_mismatches, 1);
        assert_eq!(f.hashes.stats().hits, 0);
    }

    #[tokio::test]
    async fn corrupted_out_of_order_is_rejected() {
        let f = Fixture::new(PL, LEN).await;
        let p = f.piece(0);
        for c in f.chunks(p).iter().rev() {
            f.write(c, c.chunk_index == 1);
        }
        assert!(!f.verify(p));
        assert_eq!(f.hashes.stats().fallbacks, 1);
    }

    #[tokio::test]
    async fn bad_memory_hash_of_a_good_piece_is_rescued_by_disk() {
        let f = Fixture::new(PL, LEN).await;
        let p = f.piece(0);
        for c in f.chunks(p) {
            f.write(&c, false);
        }
        // Simulate a bug: the state was fed something other than what reached disk.
        f.hashes.on_chunk_written(p, 0, (b"not the data", b""));
        let rest: u32 = f.chunks(p).iter().map(|c| c.size).sum::<u32>() - 12;
        let junk = vec![0u8; rest as usize];
        f.hashes.on_chunk_written(p, 12, (&junk, b""));
        assert!(f.verify(p));
        assert_eq!(f.hashes.stats().memory_mismatches, 1);
    }

    #[tokio::test]
    async fn stolen_piece_completes_from_disk() {
        let f = Fixture::new(PL, LEN).await;
        let p = f.piece(1);
        let chunks = f.chunks(p);
        // The first owner writes two chunks, then the piece is stolen
        // (`acquire_next_piece` invalidates it) and the thief writes the rest.
        f.write(&chunks[0], false);
        f.write(&chunks[1], false);
        f.hashes.invalidate(p);
        f.write(&chunks[2], false);
        f.write(&chunks[3], false);
        assert!(f.verify(p));
        assert_eq!(f.hashes.stats().fallbacks, 1);
        assert_eq!(f.hashes.stats().hits, 0);
    }

    #[tokio::test]
    async fn requeued_piece_downloaded_again_is_a_hit() {
        let f = Fixture::new(PL, LEN).await;
        let p = f.piece(1);
        let chunks = f.chunks(p);
        // The owner dies after one chunk; the piece is requeued and redone in order.
        f.write(&chunks[0], false);
        f.hashes.invalidate(p);
        for c in &chunks {
            f.write(c, false);
        }
        assert!(f.verify(p));
        assert_eq!(f.preads(), 0);
        assert_eq!(f.hashes.stats().hits, 1);
    }

    #[tokio::test]
    async fn check_piece_reads_up_to_1mib_at_a_time() {
        // 4 MiB pieces: 4 reads each instead of 64.
        let f = Fixture::new(4 << 20, (4 << 20) + 300_000).await;
        for c in f.chunks(f.piece(0)).iter().chain(&f.chunks(f.piece(1))) {
            f.write(c, false);
        }
        assert!(f.fo().check_piece(f.piece(0)).unwrap());
        assert_eq!(f.preads(), 4);
        assert!(f.fo().check_piece(f.piece(1)).unwrap());
        assert_eq!(f.preads(), 1);
    }
}
