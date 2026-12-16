//! Coordinates piece download state by wrapping ChunkTracker with inflight piece tracking.
//!
//! This module provides the [`PieceTracker`] type which encapsulates the relationship between
//! queued pieces (in ChunkTracker) and in-flight pieces (being downloaded by a peer).
//!
//! The key invariant maintained is: a piece is in exactly one state at any time:
//! - HAVE (completed)
//! - QUEUED (available to download)
//! - IN_FLIGHT (currently being downloaded)
//! - NOT_NEEDED (not selected for download)

use std::{
    collections::{HashMap, HashSet},
    sync::atomic::{AtomicU16, Ordering},
    time::{Duration, Instant},
};

use buffers::ByteBuf;
use librqbit_core::lengths::ValidPieceIndex;
use peer_binary_protocol::Piece;

use crate::{
    chunk_tracker::{ChunkMarkingResult, ChunkTracker},
    file_info::FileInfo,
    type_aliases::{BS, FileInfos, FilePriorities, PeerHandle},
};

/// Tracks a piece currently being downloaded.
#[derive(Debug, Clone)]
pub struct InflightPiece {
    pub peer: PeerHandle,
    pub started: Instant,
}

/// Result of attempting to acquire a piece.
#[derive(Debug)]
pub enum AcquireResult {
    /// A new piece was reserved from the queue.
    Reserved(ValidPieceIndex),
    /// A piece was stolen from a slower peer.
    Stolen {
        piece: ValidPieceIndex,
        from_peer: PeerHandle,
    },
    /// No pieces are available for this peer.
    NoneAvailable,
}

/// Parameters for acquiring a piece.
pub struct AcquireRequest<'a, I, P, S>
where
    I: Iterator<Item = ValidPieceIndex>,
    P: Fn(ValidPieceIndex) -> bool,
    S: Fn(ValidPieceIndex) -> bool,
{
    /// The peer requesting a piece.
    pub peer: PeerHandle,
    /// The peer's average piece download time (for steal calculations).
    pub peer_avg_time: Option<Duration>,
    /// Priority pieces to check first (e.g., for streaming).
    pub priority_pieces: I,
    /// File download priority ordering.
    pub file_priorities: &'a FilePriorities,
    /// When set, pick a random queued piece among the files with the lowest rank
    /// (indexed by file; missing entries are rank 0) instead of going in file order.
    pub random_order: Option<&'a [u8]>,
    /// File metadata for iterating pieces.
    pub file_infos: &'a FileInfos,
    /// How many connected peers have each piece, indexed by piece. Used to prefer rare
    /// pieces; missing entries count as 0, so an empty slice keeps the plain order.
    pub availability: &'a [AtomicU16],
    /// Returns true if the peer has the given piece.
    pub peer_has_piece: P,
    /// The peer's bitfield, if there is one. It must agree with `peer_has_piece`: the
    /// queue scans AND it with the queue 64 pieces at a time. `None` checks
    /// `peer_has_piece` on every queued piece instead.
    pub peer_bitfield: Option<&'a BS>,
    /// Returns true if the piece can be stolen (e.g., not locked for writing).
    pub can_steal: S,
}

/// In in-order mode, how many of the next pieces (in download order) the peer has are
/// considered; the rarest of them is taken. Small, so playback stays nearly sequential.
pub const IN_ORDER_RAREST_WINDOW: usize = 16;

fn availability_of(availability: &[AtomicU16], piece: ValidPieceIndex) -> u16 {
    availability
        .get(piece.get_usize())
        .map_or(0, |a| a.load(Ordering::Relaxed))
}

/// The rarest of the first `window` candidates, ties broken at random so that peers
/// moving through the same window in step spread over different pieces (and then have
/// something to trade). With no availability data this is the first candidate.
fn rarest_in_window(
    mut candidates: impl Iterator<Item = ValidPieceIndex>,
    availability: &[AtomicU16],
    window: usize,
) -> Option<ValidPieceIndex> {
    if availability.is_empty() {
        return candidates.next();
    }
    let mut pick = RarestPick::default();
    for piece in candidates.take(window) {
        pick.offer(0, piece, availability);
    }
    pick.finish()
}

/// Picks, from the pieces offered, one with the lowest (rank, availability), uniformly
/// at random among ties (reservoir sampling).
#[derive(Default)]
struct RarestPick {
    best: Option<(u8, u16, ValidPieceIndex)>,
    ties: u32,
}

impl RarestPick {
    /// True if a piece of this rank can't win; lets the caller skip it cheaply.
    fn rank_is_worse(&self, rank: u8) -> bool {
        self.best.is_some_and(|(r, _, _)| rank > r)
    }

    fn offer(&mut self, rank: u8, piece: ValidPieceIndex, availability: &[AtomicU16]) {
        use rand::RngExt;
        let count = availability_of(availability, piece);
        match self.best {
            Some((r, c, _)) if (rank, count) > (r, c) => return,
            Some((r, c, _)) if (rank, count) == (r, c) => {}
            _ => self.ties = 0,
        }
        // The n-th tied candidate replaces the pick with chance 1/n.
        self.ties += 1;
        if self.ties == 1 || rand::rng().random_range(0..self.ties) == 0 {
            self.best = Some((rank, count, piece));
        }
    }

    fn finish(self) -> Option<ValidPieceIndex> {
        self.best.map(|(_, _, p)| p)
    }
}

/// Coordinates piece download state.
///
/// Wraps a [`ChunkTracker`] with tracking of which pieces are currently being downloaded
/// (in-flight) and by which peer. This ensures that:
///
/// - A piece is only assigned to one peer at a time (unless stolen)
/// - Pieces are properly requeued when a peer dies
/// - State transitions maintain invariants
pub struct PieceTracker {
    chunks: ChunkTracker,
    inflight: HashMap<ValidPieceIndex, InflightPiece>,
}

impl PieceTracker {
    // === CONSTRUCTION ===

    /// Create a new PieceTracker wrapping the given ChunkTracker.
    pub fn new(chunks: ChunkTracker) -> Self {
        Self {
            chunks,
            inflight: HashMap::new(),
        }
    }

    /// The pieces being downloaded right now.
    pub fn inflight_pieces(&self) -> impl Iterator<Item = ValidPieceIndex> + '_ {
        self.inflight.keys().copied()
    }

    /// Read-only access to the underlying ChunkTracker.
    pub fn chunks(&self) -> &ChunkTracker {
        &self.chunks
    }

    /// Consume the PieceTracker, requeuing any in-flight pieces.
    ///
    /// This is used when pausing a torrent - any pieces that were being downloaded
    /// need to be put back in the queue so they can be re-downloaded on resume.
    pub fn into_chunks(mut self) -> ChunkTracker {
        // Requeue all in-flight pieces so they'll be re-downloaded on resume
        for piece in self.inflight.into_keys() {
            self.chunks.mark_piece_broken_if_not_have(piece);
        }
        self.chunks
    }

    // === PIECE ACQUISITION ===

    /// Attempt to acquire a piece for the requesting peer.
    ///
    /// The acquisition strategy is:
    /// 1. Try to steal a piece from a peer that's 10x slower
    /// 2. Try to reserve a piece from the queue (priority pieces first)
    /// 3. Try to steal a piece from a peer that's 3x slower
    ///
    /// If `Stolen` is returned, the caller MUST call `peers.on_steal()` to notify
    /// the old peer and update counters.
    pub fn acquire_piece<I, P, S>(&mut self, mut req: AcquireRequest<I, P, S>) -> AcquireResult
    where
        I: Iterator<Item = ValidPieceIndex>,
        P: Fn(ValidPieceIndex) -> bool,
        S: Fn(ValidPieceIndex) -> bool,
    {
        // 1. Try steal with 10x threshold (very slow peer)
        if let Some(result) = self.try_steal(&req, 10.0) {
            return result;
        }

        // 2. Try reserve from priority_pieces then queued pieces
        // First check priority pieces that aren't already downloaded or in-flight
        for piece in &mut req.priority_pieces {
            if !self.chunks.is_piece_have(piece)
                && !self.inflight.contains_key(&piece)
                && (req.peer_has_piece)(piece)
            {
                return self.reserve_piece(piece, req.peer);
            }
        }

        if let Some(ranks) = req.random_order {
            return match self.pick_random(&req, ranks) {
                Some(piece) => self.reserve_piece(piece, req.peer),
                None => self
                    .try_steal(&req, 3.0)
                    .unwrap_or(AcquireResult::NoneAvailable),
            };
        }

        // Then the next queued pieces the peer has, in file order (queued pieces are
        // never in-flight), scanned 64 at a time; the rarest of the first few is taken.
        let candidates = self.chunks.iter_queued_pieces_for_peer(
            req.file_priorities,
            req.file_infos,
            req.peer_bitfield,
            &req.peer_has_piece,
        );
        if let Some(piece) = rarest_in_window(candidates, req.availability, IN_ORDER_RAREST_WINDOW)
        {
            return self.reserve_piece(piece, req.peer);
        }

        // 3. Try steal with 3x threshold (moderately slow peer)
        if let Some(result) = self.try_steal(&req, 3.0) {
            return result;
        }

        AcquireResult::NoneAvailable
    }

    /// The least available queued piece the peer has, among those in the files of the
    /// lowest rank that has any. Ties are broken uniformly at random.
    fn pick_random<I, P, S>(
        &self,
        req: &AcquireRequest<I, P, S>,
        ranks: &[u8],
    ) -> Option<ValidPieceIndex>
    where
        I: Iterator<Item = ValidPieceIndex>,
        P: Fn(ValidPieceIndex) -> bool,
        S: Fn(ValidPieceIndex) -> bool,
    {
        if !req.availability.is_empty() {
            return self.pick_rarest(req, ranks);
        }
        use rand::RngExt;
        let peer = req.peer_bitfield;
        let has = &req.peer_has_piece;
        let rank_of = |file: usize| ranks.get(file).copied().unwrap_or(0);
        let count = |f: &FileInfo| {
            self.chunks
                .count_queued_in(f.piece_range_usize(), peer, has)
        };

        // Count the candidates of the lowest rank that has any. A piece shared by two
        // files counts once for each.
        let mut best: Option<(u8, u32)> = None;
        for (file, f) in self.chunks.iter_unfinished_files(req.file_infos) {
            let rank = rank_of(file);
            if best.is_some_and(|(r, _)| rank > r) {
                continue;
            }
            let n = count(f);
            best = match best {
                _ if n == 0 => best,
                Some((r, total)) if r == rank => Some((r, total + n)),
                _ => Some((rank, n)),
            };
        }
        let (rank, total) = best?;

        // Then take the k-th of them, k uniform.
        let mut k = rand::rng().random_range(0..total);
        for (file, f) in self.chunks.iter_unfinished_files(req.file_infos) {
            if rank_of(file) != rank {
                continue;
            }
            match self
                .chunks
                .nth_queued_in(f.piece_range_usize(), peer, has, k)
            {
                Ok(piece) => {
                    debug_assert!(has(piece), "peer_bitfield disagrees with peer_has_piece");
                    return Some(piece);
                }
                Err(n) => k -= n,
            }
        }
        None
    }

    /// Like [`Self::pick_random`] with availability data: the least available queued
    /// piece the peer has among the lowest-rank files, ties broken at random. Walks only
    /// the queued pieces the peer has, 64 pieces at a time.
    fn pick_rarest<I, P, S>(
        &self,
        req: &AcquireRequest<I, P, S>,
        ranks: &[u8],
    ) -> Option<ValidPieceIndex>
    where
        I: Iterator<Item = ValidPieceIndex>,
        P: Fn(ValidPieceIndex) -> bool,
        S: Fn(ValidPieceIndex) -> bool,
    {
        let mut pick = RarestPick::default();
        for (file, f) in self.chunks.iter_unfinished_files(req.file_infos) {
            let rank = ranks.get(file).copied().unwrap_or(0);
            if pick.rank_is_worse(rank) {
                continue;
            }
            for piece in self
                .chunks
                .iter_queued_in(f.piece_range_usize(), req.peer_bitfield)
                .filter(|p| (req.peer_has_piece)(*p))
            {
                pick.offer(rank, piece, req.availability);
            }
        }
        pick.finish()
    }

    /// Reserve a piece: remove from queue, add to inflight.
    fn reserve_piece(&mut self, piece: ValidPieceIndex, peer: PeerHandle) -> AcquireResult {
        self.chunks.reserve_needed_piece(piece);
        self.inflight.insert(
            piece,
            InflightPiece {
                peer,
                started: Instant::now(),
            },
        );
        AcquireResult::Reserved(piece)
    }

    /// Try to steal a piece from a slower peer.
    fn try_steal<I, P, S>(
        &mut self,
        req: &AcquireRequest<I, P, S>,
        threshold: f64,
    ) -> Option<AcquireResult>
    where
        I: Iterator<Item = ValidPieceIndex>,
        P: Fn(ValidPieceIndex) -> bool,
        S: Fn(ValidPieceIndex) -> bool,
    {
        let my_avg = req.peer_avg_time?;
        let min_elapsed = Duration::from_secs_f64(my_avg.as_secs_f64() * threshold);

        // Find the slowest piece from another peer that exceeds threshold
        // and that the stealing peer actually has (can download)
        let (piece, old_peer, _) = self
            .inflight
            .iter()
            .filter(|(_, info)| info.peer != req.peer)
            .filter(|(p, _)| (req.peer_has_piece)(**p))
            .map(|(p, info)| (*p, info.peer, info.started.elapsed()))
            .filter(|(_, _, elapsed)| *elapsed >= min_elapsed)
            .max_by_key(|(_, _, elapsed)| *elapsed)?;

        // Check can_steal (e.g., per_piece_lock)
        if !(req.can_steal)(piece) {
            return None;
        }

        // Update ownership (piece stays in inflight, just changes owner)
        let info = self.inflight.get_mut(&piece)?;
        info.peer = req.peer;
        info.started = Instant::now();

        Some(AcquireResult::Stolen {
            piece,
            from_peer: old_peer,
        })
    }

    // === PIECE COMPLETION ===

    /// Remove piece from inflight tracking (e.g., after all chunks received).
    ///
    /// Returns download duration if piece was in-flight.
    /// Note: Does NOT mark the piece as downloaded - caller should do hash check
    /// and then call `mark_piece_hash_ok` or `mark_piece_hash_failed`.
    pub fn take_inflight(&mut self, piece: ValidPieceIndex) -> Option<Duration> {
        let inflight = self.inflight.remove(&piece)?;
        Some(inflight.started.elapsed())
    }

    /// Mark piece as downloaded after successful hash verification.
    pub fn mark_piece_hash_ok(&mut self, piece: ValidPieceIndex) {
        self.chunks.mark_piece_downloaded(piece);
    }

    /// Mark piece as failed after hash verification failure - requeues the piece.
    pub fn mark_piece_hash_failed(&mut self, piece: ValidPieceIndex) {
        self.chunks.mark_piece_broken_if_not_have(piece);
    }

    /// Release all pieces owned by a peer (on peer death).
    ///
    /// Moves all pieces owned by the peer from IN_FLIGHT back to QUEUED.
    /// Returns the pieces released.
    pub fn release_pieces_owned_by(&mut self, peer: PeerHandle) -> Vec<ValidPieceIndex> {
        // Collect pieces to release (can't modify while iterating)
        let pieces_to_release: Vec<_> = self
            .inflight
            .iter()
            .filter(|(_, info)| info.peer == peer)
            .map(|(p, _)| *p)
            .collect();

        for piece in pieces_to_release.iter().copied() {
            self.inflight.remove(&piece);
            self.chunks.mark_piece_broken_if_not_have(piece);
        }
        pieces_to_release
    }

    // === QUERIES ===

    /// Get the inflight info for a piece, if it's currently being downloaded.
    pub fn get_inflight(&self, piece: ValidPieceIndex) -> Option<&InflightPiece> {
        self.inflight.get(&piece)
    }

    /// Check if a piece is currently in-flight.
    #[allow(dead_code)]
    pub fn is_inflight(&self, piece: ValidPieceIndex) -> bool {
        self.inflight.contains_key(&piece)
    }

    /// Get the number of pieces currently in-flight.
    #[allow(dead_code)]
    pub fn inflight_count(&self) -> usize {
        self.inflight.len()
    }

    // === PASS-THROUGH METHODS ===

    /// Mark a chunk as downloaded. Returns the result indicating if the piece is complete.
    pub fn mark_chunk_downloaded(
        &mut self,
        piece: &Piece<ByteBuf<'_>>,
    ) -> Option<ChunkMarkingResult> {
        self.chunks.mark_chunk_downloaded(piece)
    }

    /// Update which files are selected for download.
    pub fn update_only_files(
        &mut self,
        file_infos: &FileInfos,
        new_only_files: &HashSet<usize>,
    ) -> anyhow::Result<crate::chunk_tracker::HaveNeededSelected> {
        self.chunks.update_only_files(file_infos, new_only_files)
    }

    /// Update per-file have bytes when a piece completes. Returns remaining bytes for the file.
    pub fn update_file_have_on_piece_completed(
        &mut self,
        piece_id: ValidPieceIndex,
        file_id: usize,
        file_info: &FileInfo,
    ) -> u64 {
        self.chunks
            .update_file_have_on_piece_completed(piece_id, file_id, file_info)
    }

    /// Flush the have pieces bitfield to disk.
    pub fn flush_have_pieces(&mut self, flush_async: bool) -> anyhow::Result<()> {
        self.chunks.get_have_pieces_mut().flush(flush_async)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{bitv::BitV as BitVTrait, type_aliases::BF};
    use librqbit_core::lengths::Lengths;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    fn peer(id: u8) -> PeerHandle {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, id)), 6881)
    }

    /// Create a simple ChunkTracker for testing.
    /// Creates a torrent with the specified number of pieces, all selected.
    fn make_test_chunk_tracker(num_pieces: u32) -> ChunkTracker {
        // Create a simple single-file torrent
        let piece_length = 16384u32; // 16KB pieces
        let total_length = piece_length as u64 * num_pieces as u64;

        let lengths = Lengths::new(total_length, piece_length).unwrap();

        let bf_len = lengths.piece_bitfield_bytes();

        // No pieces downloaded yet (empty have)
        let have = BF::from_boxed_slice(vec![0u8; bf_len].into_boxed_slice());

        // All pieces selected
        let mut selected = BF::from_boxed_slice(vec![0u8; bf_len].into_boxed_slice());
        for i in 0..num_pieces as usize {
            selected.set(i, true);
        }

        // Single file spanning all pieces
        let file_infos = vec![crate::file_info::FileInfo {
            relative_filename: "test.dat".into(),
            offset_in_torrent: 0,
            len: total_length,
            piece_range: 0..num_pieces,
            attrs: Default::default(),
        }];

        ChunkTracker::new(have.into_dyn(), selected, lengths, &file_infos).unwrap()
    }

    fn make_test_file_infos(num_pieces: u32) -> FileInfos {
        let piece_length = 16384u64;
        vec![crate::file_info::FileInfo {
            relative_filename: "test.dat".into(),
            offset_in_torrent: 0,
            len: piece_length * num_pieces as u64,
            piece_range: 0..num_pieces,
            attrs: Default::default(),
        }]
    }

    fn make_default_file_priorities(file_infos: &FileInfos) -> FilePriorities {
        (0..file_infos.len()).collect()
    }

    #[test]
    fn test_new_piece_tracker() {
        let chunks = make_test_chunk_tracker(10);
        let tracker = PieceTracker::new(chunks);
        assert_eq!(tracker.inflight_count(), 0);
    }

    #[test]
    fn test_reserve_piece_from_queue() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            random_order: None,
            file_infos: &file_infos,
            availability: &[],
            peer_has_piece: |_| true, // Peer has all pieces
            peer_bitfield: None,
            can_steal: |_| true,
        });

        // Should reserve piece 0 (first in queue)
        match result {
            AcquireResult::Reserved(piece) => {
                assert_eq!(piece.get(), 0);
                assert!(tracker.is_inflight(piece));
                assert_eq!(tracker.inflight_count(), 1);
            }
            _ => panic!("Expected Reserved, got {:?}", result),
        }
    }

    #[test]
    fn test_reserve_filters_by_peer_has_piece() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Peer only has piece 2 and later
        // Note: iter_queued_pieces iterates in order: first, last, middle
        // So for 0..5: 0, 4, 1, 2, 3
        // With filter >= 2, we get 4 first (skips 0, takes 4)
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            random_order: None,
            file_infos: &file_infos,
            availability: &[],
            peer_has_piece: |p| p.get() >= 2,
            peer_bitfield: None,
            can_steal: |_| true,
        });

        match result {
            AcquireResult::Reserved(piece) => {
                // Got piece 4 (first one peer has in iteration order)
                assert!(piece.get() >= 2, "Should have gotten a piece >= 2");
            }
            _ => panic!("Expected Reserved, got {:?}", result),
        }
    }

    #[test]
    fn test_complete_piece() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Reserve a piece first
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            random_order: None,
            file_infos: &file_infos,
            availability: &[],
            peer_has_piece: |_| true,
            peer_bitfield: None,
            can_steal: |_| true,
        });

        let piece = match result {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };

        // Complete the piece (take_inflight + hash check + mark_piece_hash_ok)
        let duration = tracker.take_inflight(piece);
        assert!(duration.is_some());
        assert!(!tracker.is_inflight(piece));
        // Simulate successful hash check
        tracker.mark_piece_hash_ok(piece);
        assert!(tracker.chunks().is_piece_have(piece));
    }

    #[test]
    fn test_fail_piece_requeues() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Reserve piece 0
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            random_order: None,
            file_infos: &file_infos,
            availability: &[],
            peer_has_piece: |_| true,
            peer_bitfield: None,
            can_steal: |_| true,
        });

        let piece = match result {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };

        assert!(tracker.is_inflight(piece));

        // Fail the piece (take_inflight + hash check fails + mark_piece_hash_failed)
        let duration = tracker.take_inflight(piece);
        assert!(duration.is_some());
        // Simulate failed hash check
        tracker.mark_piece_hash_failed(piece);

        // Should no longer be in-flight
        assert!(!tracker.is_inflight(piece));
        // Should not be in have
        assert!(!tracker.chunks().is_piece_have(piece));
        // Should be back in queue - verify by trying to reserve it again
        let result2 = tracker.acquire_piece(AcquireRequest {
            peer: peer(2),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            random_order: None,
            file_infos: &file_infos,
            availability: &[],
            peer_has_piece: |p| p == piece, // Only has the failed piece
            peer_bitfield: None,
            can_steal: |_| true,
        });

        match result2 {
            AcquireResult::Reserved(p) => assert_eq!(p, piece),
            _ => panic!("Expected piece to be re-reservable after fail"),
        }
    }

    #[test]
    fn test_release_pieces_owned_by_peer() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        let peer_a = peer(1);
        let peer_b = peer(2);

        // Peer A reserves first two pieces (order: 0, 4, 1, 2, 3)
        // So peer A gets pieces 0 and 4
        let piece_a1 = match tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            random_order: None,
            file_infos: &file_infos,
            availability: &[],
            peer_has_piece: |_| true,
            peer_bitfield: None,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };
        let piece_a2 = match tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            random_order: None,
            file_infos: &file_infos,
            availability: &[],
            peer_has_piece: |_| true,
            peer_bitfield: None,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };

        // Peer B reserves next piece
        let piece_b = match tracker.acquire_piece(AcquireRequest {
            peer: peer_b,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            random_order: None,
            file_infos: &file_infos,
            availability: &[],
            peer_has_piece: |_| true,
            peer_bitfield: None,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };

        assert_eq!(tracker.inflight_count(), 3);
        assert!(tracker.is_inflight(piece_a1));
        assert!(tracker.is_inflight(piece_a2));
        assert!(tracker.is_inflight(piece_b));

        // Peer A dies
        let released = tracker.release_pieces_owned_by(peer_a);
        assert_eq!(released.len(), 2);
        assert_eq!(tracker.inflight_count(), 1); // Only peer B's piece remains

        // Verify peer B's piece is still in-flight
        assert!(tracker.is_inflight(piece_b));
        // Verify peer A's pieces are no longer in-flight
        assert!(!tracker.is_inflight(piece_a1));
        assert!(!tracker.is_inflight(piece_a2));
    }

    #[test]
    fn test_into_chunks_requeues_inflight() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Reserve pieces 0 and 1
        tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            random_order: None,
            file_infos: &file_infos,
            availability: &[],
            peer_has_piece: |_| true,
            peer_bitfield: None,
            can_steal: |_| true,
        });
        tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            random_order: None,
            file_infos: &file_infos,
            availability: &[],
            peer_has_piece: |_| true,
            peer_bitfield: None,
            can_steal: |_| true,
        });

        assert_eq!(tracker.inflight_count(), 2);

        // Convert back to chunks (simulates pause)
        let chunks = tracker.into_chunks();

        // Create a new tracker and verify pieces are back in queue
        let mut new_tracker = PieceTracker::new(chunks);
        let result = new_tracker.acquire_piece(AcquireRequest {
            peer: peer(2),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            random_order: None,
            file_infos: &file_infos,
            availability: &[],
            peer_has_piece: |_| true,
            peer_bitfield: None,
            can_steal: |_| true,
        });

        // Should get piece 0 again (was requeued)
        match result {
            AcquireResult::Reserved(p) => assert_eq!(p.get(), 0),
            _ => panic!("Expected to reserve piece 0 after into_chunks"),
        }
    }

    #[test]
    fn test_priority_pieces_checked_first() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Priority pieces: piece 3, then piece 2
        let piece3 = tracker
            .chunks()
            .get_lengths()
            .validate_piece_index(3)
            .unwrap();
        let piece2 = tracker
            .chunks()
            .get_lengths()
            .validate_piece_index(2)
            .unwrap();
        let priority = vec![piece3, piece2];

        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: priority.into_iter(),
            file_priorities: &file_priorities,
            random_order: None,
            file_infos: &file_infos,
            availability: &[],
            peer_has_piece: |_| true,
            peer_bitfield: None,
            can_steal: |_| true,
        });

        // Should get piece 3 (first priority piece)
        match result {
            AcquireResult::Reserved(p) => assert_eq!(p.get(), 3),
            _ => panic!("Expected Reserved(3), got {:?}", result),
        }
    }

    #[test]
    fn test_none_available_when_no_pieces() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Peer has no pieces
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            random_order: None,
            file_infos: &file_infos,
            availability: &[],
            peer_has_piece: |_| false, // Peer has nothing
            peer_bitfield: None,
            can_steal: |_| true,
        });

        match result {
            AcquireResult::NoneAvailable => {}
            _ => panic!("Expected NoneAvailable, got {:?}", result),
        }
    }

    #[test]
    fn test_take_inflight_nonexistent_piece_returns_none() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);
        let piece = tracker
            .chunks()
            .get_lengths()
            .validate_piece_index(0)
            .unwrap();

        // Try to take a piece that's not in-flight
        let result = tracker.take_inflight(piece);
        assert!(result.is_none());
    }

    #[test]
    fn test_steal_only_pieces_peer_has() {
        // This test verifies the fix for a bug where try_steal didn't check
        // if the stealing peer actually has the piece in their bitfield.
        // Without this check, a peer could "steal" a piece they can't download,
        // leaving it stuck in inflight forever.

        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        let peer_a = peer(1);
        let peer_b = peer(2);

        // Peer A reserves pieces 0 and 4 (first two in iteration order)
        let piece_0 = match tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            random_order: None,
            file_infos: &file_infos,
            availability: &[],
            peer_has_piece: |_| true,
            peer_bitfield: None,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => {
                assert_eq!(p.get(), 0);
                p
            }
            _ => panic!("Expected Reserved"),
        };

        let piece_4 = match tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            random_order: None,
            file_infos: &file_infos,
            availability: &[],
            peer_has_piece: |_| true,
            peer_bitfield: None,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => {
                assert_eq!(p.get(), 4);
                p
            }
            _ => panic!("Expected Reserved"),
        };

        // Sleep briefly so pieces become stealable
        std::thread::sleep(Duration::from_millis(5));

        // Peer B tries to acquire with:
        // - Very short avg_time (1ms) so 3x threshold = 3ms < 5ms elapsed
        // - peer_has_piece returns true ONLY for piece 4, NOT piece 0
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer_b,
            peer_avg_time: Some(Duration::from_millis(1)),
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            random_order: None,
            file_infos: &file_infos,
            availability: &[],
            peer_has_piece: |p| p.get() == 4, // Peer B only has piece 4
            peer_bitfield: None,
            can_steal: |_| true,
        });

        // Should steal piece 4 (which peer B has), NOT piece 0 (which peer B doesn't have)
        match result {
            AcquireResult::Stolen { piece, from_peer } => {
                assert_eq!(piece, piece_4, "Should steal piece 4 (the one peer B has)");
                assert_eq!(from_peer, peer_a);
                // Verify piece 0 is still owned by peer A (wasn't stolen)
                assert_eq!(tracker.get_inflight(piece_0).unwrap().peer, peer_a);
            }
            _ => panic!("Expected Stolen, got {:?}", result),
        }
    }

    fn two_file_setup() -> (PieceTracker, FileInfos) {
        let piece_length = 16384u32;
        let lengths = Lengths::new(piece_length as u64 * 10, piece_length).unwrap();
        let bf_len = lengths.piece_bitfield_bytes();
        let have = BF::from_boxed_slice(vec![0u8; bf_len].into_boxed_slice());
        let mut selected = BF::from_boxed_slice(vec![0u8; bf_len].into_boxed_slice());
        for i in 0..10 {
            selected.set(i, true);
        }
        let file = |name: &str, n: u32| crate::file_info::FileInfo {
            relative_filename: name.into(),
            offset_in_torrent: piece_length as u64 * n as u64,
            len: piece_length as u64 * 5,
            piece_range: n..n + 5,
            attrs: Default::default(),
        };
        let file_infos = vec![file("a", 0), file("b", 5)];
        let chunks = ChunkTracker::new(have.into_dyn(), selected, lengths, &file_infos).unwrap();
        (PieceTracker::new(chunks), file_infos)
    }

    fn acquire_random(
        tracker: &mut PieceTracker,
        file_infos: &FileInfos,
        ranks: &[u8],
    ) -> Option<u32> {
        let file_priorities = make_default_file_priorities(file_infos);
        match tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            random_order: Some(ranks),
            file_infos,
            availability: &[],
            peer_has_piece: |_| true,
            peer_bitfield: None,
            can_steal: |_| false,
        }) {
            AcquireResult::Reserved(p) => Some(p.get()),
            AcquireResult::NoneAvailable => None,
            r => panic!("unexpected {r:?}"),
        }
    }

    #[test]
    fn test_random_order_takes_each_piece_once() {
        let (mut tracker, file_infos) = two_file_setup();
        let mut got: Vec<u32> =
            std::iter::from_fn(|| acquire_random(&mut tracker, &file_infos, &[])).collect();
        got.sort_unstable();
        assert_eq!(got, (0..10).collect::<Vec<_>>());
    }

    #[test]
    fn test_random_order_is_not_in_order() {
        // 20 tries of 10 pieces each all coming out in order would mean it is not random.
        let in_order = (0..20).all(|_| {
            let (mut tracker, file_infos) = two_file_setup();
            let got: Vec<u32> =
                std::iter::from_fn(|| acquire_random(&mut tracker, &file_infos, &[])).collect();
            got.windows(2).all(|w| w[0] < w[1])
        });
        assert!(!in_order);
    }

    #[test]
    fn test_random_order_lowest_rank_first() {
        let (mut tracker, file_infos) = two_file_setup();
        let got: Vec<u32> =
            std::iter::from_fn(|| acquire_random(&mut tracker, &file_infos, &[1, 0])).collect();
        assert!(got[..5].iter().all(|p| (5..10).contains(p)), "{got:?}");
        assert!(got[5..].iter().all(|p| (0..5).contains(p)), "{got:?}");
    }

    /// A random multi-file torrent: file sizes from 0 to a few hundred pieces, files
    /// that share a piece at their boundary, some files unselected, random done pieces.
    fn random_torrent(rng: &mut rand::rngs::SmallRng) -> (PieceTracker, FileInfos) {
        use rand::RngExt;
        let piece_length = 1024u32;
        let mut offset = 0u64;
        let mut file_infos = Vec::new();
        for i in 0..rng.random_range(1..8usize) {
            let len = match rng.random_range(0..6) {
                0 => 0,
                1 => rng.random_range(1..=piece_length as u64),
                2 => rng.random_range(1..4 * piece_length as u64),
                _ => rng.random_range(1..300 * piece_length as u64),
            };
            let start = u32::try_from(offset / piece_length as u64).unwrap();
            let end = u32::try_from((offset + len).div_ceil(piece_length as u64)).unwrap();
            file_infos.push(crate::file_info::FileInfo {
                relative_filename: format!("f{i}").into(),
                offset_in_torrent: offset,
                len,
                piece_range: start..end.max(start),
                attrs: Default::default(),
            });
            offset += len;
        }
        let lengths = Lengths::new(offset.max(1), piece_length).unwrap();
        let selected_files: Vec<bool> = file_infos.iter().map(|_| rng.random_bool(0.8)).collect();
        let selected = crate::chunk_tracker::compute_selected_pieces(
            &lengths,
            |id| selected_files[id],
            &file_infos,
        );
        let done = rng.random_range(0.0..1.0);
        let mut have =
            BF::from_boxed_slice(vec![0u8; lengths.piece_bitfield_bytes()].into_boxed_slice());
        for i in 0..lengths.total_pieces() as usize {
            have.set(i, rng.random_bool(done));
        }
        let chunks = ChunkTracker::new(have.into_dyn(), selected, lengths, &file_infos).unwrap();
        (PieceTracker::new(chunks), file_infos)
    }

    /// A random peer bitfield, sometimes shorter than the torrent.
    fn random_peer_bitfield(rng: &mut rand::rngs::SmallRng, pieces: usize) -> BF {
        use rand::RngExt;
        let density = rng.random_range(0.0..1.0);
        let bits = if rng.random_bool(0.2) {
            rng.random_range(0..=pieces)
        } else {
            pieces
        };
        let mut bf = BF::from_boxed_slice(vec![0u8; bits.div_ceil(8)].into_boxed_slice());
        for i in 0..bits {
            bf.set(i, rng.random_bool(density));
        }
        bf
    }

    #[test]
    fn test_in_order_pick_matches_old_order() {
        use rand::{RngExt, SeedableRng, rngs::SmallRng};
        for seed in 0..300 {
            let mut rng = SmallRng::seed_from_u64(seed);
            let (mut tracker, file_infos) = random_torrent(&mut rng);
            let pieces = tracker.chunks().get_lengths().total_pieces() as usize;
            // Priorities: a shuffled subset of the files, sometimes with a bad index.
            let mut file_priorities: FilePriorities = (0..file_infos.len())
                .filter(|_| rng.random_bool(0.9))
                .collect();
            for i in (1..file_priorities.len()).rev() {
                file_priorities.swap(i, rng.random_range(0..=i));
            }
            if rng.random_bool(0.1) {
                file_priorities.push(file_infos.len() + 3);
            }

            // Keep picking (each pick stays in flight) and compare every pick.
            for step in 0..400 {
                let bf = random_peer_bitfield(&mut rng, pieces);
                let has = |p: ValidPieceIndex| bf.get(p.get() as usize).is_some_and(|b| *b);
                let expected = tracker
                    .chunks()
                    .iter_queued_pieces(&file_priorities, &file_infos)
                    .find(|p| has(*p));
                for peer_bitfield in [None, Some(&*bf)] {
                    let got = tracker.chunks().first_queued_piece(
                        &file_priorities,
                        &file_infos,
                        peer_bitfield,
                        has,
                    );
                    assert_eq!(
                        got,
                        expected,
                        "seed {seed} step {step} bitfield {}",
                        peer_bitfield.is_some()
                    );
                }
                let result = tracker.acquire_piece(AcquireRequest {
                    peer: peer(1),
                    peer_avg_time: None,
                    priority_pieces: std::iter::empty(),
                    file_priorities: &file_priorities,
                    random_order: None,
                    file_infos: &file_infos,
                    peer_has_piece: has,
                    peer_bitfield: Some(&bf),
                    availability: &[],
                    can_steal: |_| false,
                });
                match (result, expected) {
                    (AcquireResult::Reserved(p), Some(e)) => assert_eq!(p, e, "seed {seed}"),
                    (AcquireResult::NoneAvailable, None) => {}
                    (r, e) => panic!("seed {seed}: got {r:?}, expected {e:?}"),
                }
                // Now and then a piece in flight fails its hash and goes back to the queue.
                if rng.random_bool(0.1) {
                    let p = tracker.inflight_pieces().next();
                    if let Some(p) = p {
                        tracker.take_inflight(p);
                        tracker.mark_piece_hash_failed(p);
                    }
                }
            }
        }
    }

    fn avail(counts: &[u16]) -> Vec<AtomicU16> {
        counts.iter().map(|&c| AtomicU16::new(c)).collect()
    }

    fn acquire_with(
        tracker: &mut PieceTracker,
        file_infos: &FileInfos,
        random_order: Option<&[u8]>,
        availability: &[AtomicU16],
        peer_has_piece: impl Fn(ValidPieceIndex) -> bool,
    ) -> Option<u32> {
        let file_priorities = make_default_file_priorities(file_infos);
        match tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            random_order,
            file_infos,
            availability,
            peer_has_piece,
            peer_bitfield: None,
            can_steal: |_| false,
        }) {
            AcquireResult::Reserved(p) => Some(p.get()),
            AcquireResult::NoneAvailable => None,
            r => panic!("unexpected {r:?}"),
        }
    }

    // In-order goes 0, N-1 (first and last), then 1, 2, 3, ...: with N = 40 and the
    // window W, the window is 0, 39, 1..=W-2.
    const IN_ORDER_N: u32 = 40;
    #[allow(clippy::cast_possible_truncation)] // the window is a small constant
    const W_MID: u32 = IN_ORDER_RAREST_WINDOW as u32 - 2;

    #[test]
    fn test_count_and_nth_queued_with_and_without_bitfield() {
        use rand::{RngExt, SeedableRng, rngs::SmallRng};
        for seed in 0..200 {
            let mut rng = SmallRng::seed_from_u64(seed);
            let (tracker, file_infos) = random_torrent(&mut rng);
            let chunks = tracker.chunks();
            let pieces = chunks.get_lengths().total_pieces() as usize;
            let bf = random_peer_bitfield(&mut rng, pieces);
            let has = |p: ValidPieceIndex| bf.get(p.get() as usize).is_some_and(|b| *b);
            let start = rng.random_range(0..=pieces);
            let end = rng.random_range(start..=pieces);
            let expected: Vec<_> = (start..end)
                .filter_map(|i| {
                    chunks
                        .get_lengths()
                        .validate_piece_index(i.try_into().unwrap())
                })
                .filter(|p| has(*p))
                .filter(|p| {
                    chunks
                        .iter_queued_pieces_with_file(&file_infos)
                        .any(|(_, q)| q == *p)
                })
                .collect();
            for peer_bitfield in [None, Some(&*bf)] {
                let n = chunks.count_queued_in(start..end, peer_bitfield, has);
                assert_eq!(n as usize, expected.len(), "seed {seed}");
                for (k, e) in expected.iter().enumerate() {
                    let got =
                        chunks.nth_queued_in(start..end, peer_bitfield, has, k.try_into().unwrap());
                    assert_eq!(got, Ok(*e), "seed {seed} k {k}");
                }
                assert_eq!(
                    chunks.nth_queued_in(start..end, peer_bitfield, has, n),
                    Err(n)
                );
            }
        }
    }

    #[test]
    fn test_random_order_picks_only_lowest_rank() {
        use rand::{RngExt, SeedableRng, rngs::SmallRng};
        for seed in 0..200 {
            let mut rng = SmallRng::seed_from_u64(seed);
            let (mut tracker, file_infos) = random_torrent(&mut rng);
            let pieces = tracker.chunks().get_lengths().total_pieces() as usize;
            // Sometimes shorter than the file list: missing entries are rank 0.
            let ranks: Vec<u8> = (0..rng.random_range(0..=file_infos.len()))
                .map(|_| rng.random_range(0..3))
                .collect();
            let file_priorities = make_default_file_priorities(&file_infos);
            for _ in 0..50 {
                let bf = random_peer_bitfield(&mut rng, pieces);
                let has = |p: ValidPieceIndex| bf.get(p.get() as usize).is_some_and(|b| *b);
                // Brute force: the candidates of the lowest rank that has any.
                let candidates: Vec<(u8, ValidPieceIndex)> = tracker
                    .chunks()
                    .iter_queued_pieces_with_file(&file_infos)
                    .filter(|(_, p)| has(*p))
                    .map(|(f, p)| (ranks.get(f).copied().unwrap_or(0), p))
                    .collect();
                let lowest = candidates.iter().map(|(r, _)| *r).min();
                let use_bitfield = rng.random_bool(0.5);
                let result = tracker.acquire_piece(AcquireRequest {
                    peer: peer(1),
                    peer_avg_time: None,
                    priority_pieces: std::iter::empty(),
                    file_priorities: &file_priorities,
                    random_order: Some(&ranks),
                    file_infos: &file_infos,
                    peer_has_piece: has,
                    peer_bitfield: use_bitfield.then_some(&*bf),
                    availability: &[],
                    can_steal: |_| false,
                });
                match (result, lowest) {
                    (AcquireResult::Reserved(p), Some(lowest)) => assert!(
                        candidates.contains(&(lowest, p)),
                        "seed {seed}: {p} is not a rank {lowest} candidate"
                    ),
                    (AcquireResult::NoneAvailable, None) => {}
                    (r, l) => panic!("seed {seed}: got {r:?}, lowest rank {l:?}"),
                }
            }
        }
    }

    #[test]
    fn test_random_order_is_uniform() {
        // Rank 0 file b (pieces 5..10); the peer has 6, 8 and 9 of them.
        let (mut tracker, file_infos) = two_file_setup();
        let file_priorities = make_default_file_priorities(&file_infos);
        let mut bf = BF::from_boxed_slice(vec![0u8; 2].into_boxed_slice());
        for i in [0, 1, 6, 8, 9] {
            bf.set(i, true);
        }
        let mut counts = [0u32; 10];
        for use_bitfield in [false, true] {
            for _ in 0..3000 {
                let result = tracker.acquire_piece(AcquireRequest {
                    peer: peer(1),
                    peer_avg_time: None,
                    priority_pieces: std::iter::empty(),
                    file_priorities: &file_priorities,
                    random_order: Some(&[1, 0]),
                    file_infos: &file_infos,
                    peer_has_piece: |p| bf[p.get() as usize],
                    peer_bitfield: use_bitfield.then_some(&*bf),
                    availability: &[],
                    can_steal: |_| false,
                });
                let AcquireResult::Reserved(p) = result else {
                    panic!("{result:?}");
                };
                counts[p.get() as usize] += 1;
                tracker.take_inflight(p);
                tracker.mark_piece_hash_failed(p);
            }
        }
        for (piece, n) in counts.iter().enumerate() {
            if [6, 8, 9].contains(&piece) {
                assert!((1700..2300).contains(n), "piece {piece}: {counts:?}");
            } else {
                assert_eq!(*n, 0, "piece {piece}: {counts:?}");
            }
        }
    }

    /// Picker microbenchmark (perf plan Step 0.7). Not a correctness test.
    ///
    /// 200k pieces in one file, the first half already done, 50 peers whose
    /// bitfields each hold a random half of the pieces. Each pick asks for the next
    /// peer in turn and keeps the piece (in flight), as a running download would.
    /// Reports ns per `acquire_piece` in in-order and random mode.
    ///
    /// cargo test --release -p librqbit --lib bench_acquire_piece -- --ignored --nocapture
    #[test]
    #[ignore]
    fn bench_acquire_piece() {
        const NUM_PIECES: u32 = 200_000;
        const NUM_PEERS: usize = 50;
        const PICKS: u32 = 2_000;

        fn setup() -> (PieceTracker, FileInfos) {
            let piece_length = 16384u32;
            let lengths =
                Lengths::new(piece_length as u64 * NUM_PIECES as u64, piece_length).unwrap();
            let bf_len = lengths.piece_bitfield_bytes();
            let mut have = BF::from_boxed_slice(vec![0u8; bf_len].into_boxed_slice());
            let mut selected = BF::from_boxed_slice(vec![0u8; bf_len].into_boxed_slice());
            for i in 0..NUM_PIECES as usize {
                selected.set(i, true);
                have.set(i, i < NUM_PIECES as usize / 2);
            }
            let file_infos = make_test_file_infos(NUM_PIECES);
            let chunks =
                ChunkTracker::new(have.into_dyn(), selected, lengths, &file_infos).unwrap();
            (PieceTracker::new(chunks), file_infos)
        }

        // Deterministic xorshift so every run sees the same bitfields.
        let mut x = 0x9E37_79B9_7F4A_7C15u64;
        let peers: Vec<BF> = (0..NUM_PEERS)
            .map(|_| {
                let bytes: Vec<u8> = (0..(NUM_PIECES as usize).div_ceil(8))
                    .map(|_| {
                        x ^= x << 13;
                        x ^= x >> 7;
                        x ^= x << 17;
                        x.to_le_bytes()[0]
                    })
                    .collect();
                BF::from_boxed_slice(bytes.into_boxed_slice())
            })
            .collect();

        // Availability as a live session has it: how many of the 50 peers have each piece.
        let counts: Vec<AtomicU16> = (0..NUM_PIECES as usize)
            .map(|i| {
                AtomicU16::new(u16::try_from(peers.iter().filter(|bf| bf[i]).count()).unwrap())
            })
            .collect();
        for (mode, random, availability) in [
            ("in-order", None, &[][..]),
            ("random", Some(&[][..]), &[][..]),
            ("in-order, rarest", None, &counts[..]),
            ("random, rarest", Some(&[][..]), &counts[..]),
        ] {
            let (mut tracker, file_infos) = setup();
            let file_priorities = make_default_file_priorities(&file_infos);
            let start = Instant::now();
            let mut reserved = 0u32;
            for i in 0..PICKS {
                let bf = &peers[i as usize % NUM_PEERS];
                let r = tracker.acquire_piece(AcquireRequest {
                    peer: peer(u8::try_from(i as usize % NUM_PEERS).unwrap() + 1),
                    peer_avg_time: None,
                    priority_pieces: std::iter::empty(),
                    file_priorities: &file_priorities,
                    random_order: random,
                    file_infos: &file_infos,
                    peer_has_piece: |p: ValidPieceIndex| bf[p.get() as usize],
                    peer_bitfield: Some(bf),
                    availability,
                    can_steal: |_| true,
                });
                if matches!(r, AcquireResult::Reserved(_)) {
                    reserved += 1;
                }
            }
            let elapsed = start.elapsed();
            assert_eq!(reserved, PICKS);
            println!(
                "bench_acquire_piece {mode}: {:.0} ns/pick ({PICKS} picks, {NUM_PIECES} pieces, half done, {NUM_PEERS} peers)",
                elapsed.as_nanos() as f64 / PICKS as f64
            );
        }
    }

    #[test]
    fn test_in_order_takes_rarest_in_window() {
        // Piece 3 is the rarest in the window; the piece just past it is rarer.
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(IN_ORDER_N));
        let file_infos = make_test_file_infos(IN_ORDER_N);
        let mut counts = [5u16; IN_ORDER_N as usize];
        counts[3] = 1;
        counts[W_MID as usize + 1] = 0;
        let availability = avail(&counts);
        let got = acquire_with(&mut tracker, &file_infos, None, &availability, |_| true);
        assert_eq!(got, Some(3));
    }

    #[test]
    fn test_in_order_window_ties_are_random() {
        // All equally available: any piece of the window may come first, so peers
        // in step don't all ask for the same piece.
        let file_infos = make_test_file_infos(IN_ORDER_N);
        let availability = avail(&[1; IN_ORDER_N as usize]);
        let in_window = |p: u32| p == 0 || p == IN_ORDER_N - 1 || (1..=W_MID).contains(&p);
        let mut firsts = HashSet::new();
        for _ in 0..40 {
            let mut tracker = PieceTracker::new(make_test_chunk_tracker(IN_ORDER_N));
            let got = acquire_with(&mut tracker, &file_infos, None, &availability, |_| true);
            let got = got.unwrap();
            assert!(in_window(got), "{got}");
            firsts.insert(got);
        }
        assert!(firsts.len() > 1, "{firsts:?}");
    }

    #[test]
    fn test_in_order_without_availability_keeps_order() {
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(20));
        let file_infos = make_test_file_infos(20);
        let got: Vec<u32> = (0..4)
            .filter_map(|_| acquire_with(&mut tracker, &file_infos, None, &[], |_| true))
            .collect();
        assert_eq!(got, [0, 19, 1, 2]);
    }

    #[test]
    fn test_in_order_window_counts_only_pieces_peer_has() {
        // The peer lacks 1..=6, so its window is 0, 39, 7..=W_MID+6.
        let last = W_MID as usize + 6;
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(IN_ORDER_N));
        let file_infos = make_test_file_infos(IN_ORDER_N);
        let mut counts = [5u16; IN_ORDER_N as usize];
        counts[4] = 1; // rarest overall, but the peer doesn't have it
        counts[last] = 2;
        counts[last + 1] = 2; // as rare, but past the window
        let availability = avail(&counts);
        let got = acquire_with(&mut tracker, &file_infos, None, &availability, |p| {
            !(1..=6).contains(&p.get())
        });
        assert_eq!(got, Some(u32::try_from(last).unwrap()));
    }

    #[test]
    fn test_random_order_takes_rarest_within_lowest_rank() {
        // File a (pieces 0..5) has rank 0, file b (5..10) rank 1. b's pieces are
        // rarer, but rank comes first.
        let availability = avail(&[5, 5, 3, 5, 5, 1, 1, 1, 1, 1]);
        let mut seconds = HashSet::new();
        for _ in 0..30 {
            let (mut tracker, file_infos) = two_file_setup();
            let got: Vec<u32> = std::iter::from_fn(|| {
                acquire_with(
                    &mut tracker,
                    &file_infos,
                    Some(&[0, 1]),
                    &availability,
                    |_| true,
                )
            })
            .collect();
            assert_eq!(got[0], 2, "{got:?}");
            assert!(got[..5].iter().all(|p| (0..5).contains(p)), "{got:?}");
            assert!(got[5..].iter().all(|p| (5..10).contains(p)), "{got:?}");
            seconds.insert(got[1]);
        }
        // Ties among 0, 1, 3, 4 are broken at random.
        assert!(seconds.len() > 1, "{seconds:?}");
    }

    #[test]
    fn test_random_order_rarest_among_pieces_peer_has() {
        let (mut tracker, file_infos) = two_file_setup();
        let availability = avail(&[1, 4, 4, 2, 4, 1, 1, 1, 1, 1]);
        // Rank 0 everywhere: 0 and 5..10 are rarest, but the peer has only 1..5.
        let got = acquire_with(&mut tracker, &file_infos, Some(&[]), &availability, |p| {
            (1..5).contains(&p.get())
        });
        assert_eq!(got, Some(3));
    }
}
