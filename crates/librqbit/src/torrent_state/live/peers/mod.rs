use std::{
    collections::HashSet,
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicU16, Ordering},
    },
};

use dashmap::DashMap;
use librqbit_core::lengths::ValidPieceIndex;
use parking_lot::RwLock;

use crate::{
    Error,
    torrent_state::utils::{TimedExistence, atomic_inc},
    type_aliases::{BF, PeerHandle},
};

use self::stats::{AggregatePeerStats, AggregatePeerStatsAtomic};

use super::peer::{LivePeerState, Peer, PeerRx, PeerState, PeerTx};

pub mod stats;

pub(crate) struct PeerStates {
    pub session_stats: Arc<AggregatePeerStatsAtomic>,

    // This keeps track of live addresses we connected to, for PEX.
    pub live_outgoing_peers: RwLock<HashSet<PeerHandle>>,
    pub stats: AggregatePeerStatsAtomic,
    pub states: DashMap<PeerHandle, Peer>,
    // How many live peers have each piece, one entry per piece. Updated without the
    // torrent lock: a peer's share changes only under its own entry in `states`, when
    // its bitfield changes or it enters or leaves the live state (see `on_enter_state`
    // and `on_leave_state`).
    availability: Box<[AtomicU16]>,
}

impl Drop for PeerStates {
    fn drop(&mut self) {
        for (_, p) in std::mem::take(&mut self.states).into_iter() {
            p.destroy(self);
        }
        if !std::thread::panicking() {
            debug_assert!(
                self.availability
                    .iter()
                    .all(|a| a.load(Ordering::Relaxed) == 0),
                "piece availability counts must return to 0 when all peers are gone"
            );
        }
    }
}

impl PeerStates {
    pub fn new(session_stats: Arc<AggregatePeerStatsAtomic>, total_pieces: usize) -> Self {
        Self {
            session_stats,
            live_outgoing_peers: Default::default(),
            stats: Default::default(),
            states: Default::default(),
            availability: (0..total_pieces).map(|_| AtomicU16::new(0)).collect(),
        }
    }

    /// How many live peers have each piece, one count per piece.
    pub fn availability(&self) -> &[AtomicU16] {
        &self.availability
    }

    fn add_availability(&self, bitfield: &BF) {
        for i in bitfield
            .iter_ones()
            .take_while(|&i| i < self.availability.len())
        {
            self.availability[i].fetch_add(1, Ordering::Relaxed);
        }
    }

    fn remove_availability(&self, bitfield: &BF) {
        for i in bitfield
            .iter_ones()
            .take_while(|&i| i < self.availability.len())
        {
            let prev = self.availability[i].fetch_sub(1, Ordering::Relaxed);
            debug_assert!(prev > 0, "piece {i} availability underflow");
        }
    }

    /// Bookkeeping for a peer entering `state`. Every state change goes through this
    /// and [`Self::on_leave_state`], so a live peer's bitfield is counted exactly once.
    pub(crate) fn on_enter_state(&self, state: &PeerState) {
        self.stats.inc(state);
        self.session_stats.inc(state);
        if let PeerState::Live(l) = state {
            self.add_availability(&l.bitfield);
        }
    }

    /// Bookkeeping for a peer leaving `state` (changing state, dropped or destroyed).
    pub(crate) fn on_leave_state(&self, state: &PeerState) {
        self.stats.dec(state);
        self.session_stats.dec(state);
        if let PeerState::Live(l) = state {
            self.remove_availability(&l.bitfield);
        }
    }

    /// A live peer announced `piece` with a Have message. `piece` must be in range of
    /// the peer's bitfield; counts it only if the peer did not have it already.
    pub fn on_live_have(&self, live: &mut LivePeerState, piece: usize) -> Option<()> {
        let mut bit = live.bitfield.get_mut(piece)?;
        if !*bit {
            *bit = true;
            if let Some(a) = self.availability.get(piece) {
                a.fetch_add(1, Ordering::Relaxed);
            }
        }
        Some(())
    }

    pub fn stats(&self) -> AggregatePeerStats {
        self.stats.snapshot()
    }

    pub fn add_if_not_seen(&self, addr: SocketAddr) -> Option<PeerHandle> {
        use dashmap::mapref::entry::Entry;
        match self.states.entry(addr) {
            Entry::Occupied(_) => None,
            Entry::Vacant(vac) => {
                vac.insert(Peer::new_with_outgoing_address(addr));
                atomic_inc(&self.stats.queued);
                atomic_inc(&self.session_stats.queued);

                atomic_inc(&self.stats.seen);
                atomic_inc(&self.session_stats.seen);
                Some(addr)
            }
        }
    }
    pub fn with_peer<R>(&self, addr: PeerHandle, f: impl FnOnce(&Peer) -> R) -> Option<R> {
        self.states.get(&addr).map(|e| f(e.value()))
    }

    pub fn with_peer_mut<R>(
        &self,
        addr: PeerHandle,
        reason: &'static str,
        f: impl FnOnce(&mut Peer) -> R,
    ) -> Option<R> {
        use crate::torrent_state::utils::timeit;
        timeit(reason, || self.states.get_mut(&addr))
            .map(|e| f(TimedExistence::new(e, reason).value_mut()))
    }

    pub fn with_live<R>(&self, addr: PeerHandle, f: impl FnOnce(&LivePeerState) -> R) -> Option<R> {
        self.with_peer(addr, |peer| peer.get_live().map(f))
            .flatten()
    }

    pub fn with_live_mut<R>(
        &self,
        addr: PeerHandle,
        reason: &'static str,
        f: impl FnOnce(&mut LivePeerState) -> R,
    ) -> Option<R> {
        self.with_peer_mut(addr, reason, |peer| peer.get_live_mut().map(f))
            .flatten()
    }

    pub fn drop_peer(&self, handle: PeerHandle) -> Option<Peer> {
        let p = self.states.remove(&handle).map(|r| r.1)?;
        self.on_leave_state(p.get_state());

        Some(p)
    }

    pub fn is_peer_not_interested_and_has_full_torrent(
        &self,
        handle: PeerHandle,
        total_pieces: usize,
    ) -> bool {
        self.with_live(handle, |live| {
            !live.peer_interested && live.has_full_torrent(total_pieces)
        })
        .unwrap_or(false)
    }

    pub fn mark_peer_interested(&self, handle: PeerHandle, is_interested: bool) -> Option<bool> {
        self.with_live_mut(handle, "mark_peer_interested", |live| {
            let prev = live.peer_interested;
            live.peer_interested = is_interested;
            prev
        })
    }

    pub fn update_bitfield(
        &self,
        handle: PeerHandle,
        bitfield: BF,
        total_pieces: usize,
    ) -> Option<()> {
        self.with_live_mut(handle, "update_bitfield", |live| {
            self.remove_availability(&live.bitfield);
            self.add_availability(&bitfield);
            live.bitfield = bitfield;
            self.update_seeder_flag(live, total_pieces);
        })
    }

    // Recompute the cached "this peer has the full torrent" flag after its bitfield
    // changed, keeping the aggregate seeder counters in sync. Must be called on every
    // bitfield change of a live peer.
    pub fn update_seeder_flag(&self, live: &mut LivePeerState, total_pieces: usize) {
        let seeder = live.has_full_torrent(total_pieces);
        if seeder == live.seeder {
            return;
        }
        live.seeder = seeder;
        self.stats.seeder_flag_changed(seeder);
        self.session_stats.seeder_flag_changed(seeder);
    }

    pub fn mark_peer_connecting(&self, h: PeerHandle) -> crate::Result<(PeerRx, PeerTx)> {
        let rx = self
            .with_peer_mut(h, "mark_peer_connecting", |peer| {
                peer.idle_to_connecting(self)
                    .ok_or(Error::BugInvalidPeerState)
            })
            .ok_or(Error::BugPeerNotFound)??;
        Ok(rx)
    }

    pub fn reset_peer_backoff(&self, handle: PeerHandle) {
        self.with_peer_mut(handle, "reset_peer_backoff", |p| {
            p.stats.reset_backoff();
        });
    }

    pub fn mark_peer_not_needed(&self, handle: PeerHandle) -> Option<PeerState> {
        let prev = self.with_peer_mut(handle, "mark_peer_not_needed", |peer| {
            peer.set_not_needed(self)
        })?;
        Some(prev)
    }

    pub(crate) fn on_steal(
        &self,
        from_peer: SocketAddr,
        to_peer: SocketAddr,
        stolen_idx: ValidPieceIndex,
    ) {
        self.with_peer(to_peer, |p| {
            atomic_inc(&p.stats.counters.times_i_stole);
        });
        self.with_peer(from_peer, |p| {
            atomic_inc(&p.stats.counters.times_stolen_from_me);
        });
        self.stats.inc_steals();
        self.session_stats.inc_steals();

        self.with_live_mut(from_peer, "send_cancellations", |live| {
            live.cancel_inflight_requests_for_piece(stolen_idx);
        });
    }
}

#[cfg(test)]
mod tests {
    use librqbit_core::hash_id::Id20;

    use super::*;
    use crate::stream_connect::ConnectionKind;

    const TOTAL_PIECES: usize = 8;

    fn full_bitfield() -> BF {
        BF::from_boxed_slice(vec![0xffu8; 1].into_boxed_slice())
    }

    fn empty_bitfield() -> BF {
        BF::from_boxed_slice(vec![0u8; 1].into_boxed_slice())
    }

    fn make_peer_states() -> PeerStates {
        PeerStates::new(Default::default(), TOTAL_PIECES)
    }

    // Returns the peer handle, keeping the receiving end of the peer channel alive.
    fn add_live_peer(peers: &PeerStates, addr: &str) -> (PeerHandle, PeerRx) {
        let addr: SocketAddr = addr.parse().unwrap();
        peers.add_if_not_seen(addr).unwrap();
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        peers
            .with_peer_mut(addr, "test", |peer| {
                peer.incoming_connection(Id20::default(), tx, peers, ConnectionKind::Tcp)
            })
            .unwrap()
            .unwrap();
        (addr, rx)
    }

    fn live_seeders(peers: &PeerStates) -> (u32, u32) {
        (
            peers.stats().live_seeders,
            peers.session_stats.snapshot().live_seeders,
        )
    }

    #[test]
    fn full_bitfield_counts_as_seeder_and_is_uncounted_on_disconnect() {
        let peers = make_peer_states();
        let (addr, _rx) = add_live_peer(&peers, "127.0.0.1:1234");
        assert_eq!(live_seeders(&peers), (0, 0));

        peers
            .update_bitfield(addr, empty_bitfield(), TOTAL_PIECES)
            .unwrap();
        assert_eq!(live_seeders(&peers), (0, 0));

        peers
            .update_bitfield(addr, full_bitfield(), TOTAL_PIECES)
            .unwrap();
        assert_eq!(live_seeders(&peers), (1, 1));

        // Repeated updates must not double-count.
        peers
            .update_bitfield(addr, full_bitfield(), TOTAL_PIECES)
            .unwrap();
        assert_eq!(live_seeders(&peers), (1, 1));

        peers.drop_peer(addr).unwrap();
        assert_eq!(live_seeders(&peers), (0, 0));
    }

    #[test]
    fn bitfield_completed_piece_by_piece_counts_as_seeder() {
        let peers = make_peer_states();
        let (addr, _rx) = add_live_peer(&peers, "127.0.0.1:1234");
        peers
            .update_bitfield(addr, empty_bitfield(), TOTAL_PIECES)
            .unwrap();

        for piece in 0..TOTAL_PIECES {
            peers
                .with_live_mut(addr, "test", |live| {
                    peers.on_live_have(live, piece).unwrap();
                    peers.update_seeder_flag(live, TOTAL_PIECES);
                })
                .unwrap();
            let expected = u32::from(piece == TOTAL_PIECES - 1);
            assert_eq!(live_seeders(&peers), (expected, expected));
        }
    }

    #[test]
    fn seeder_is_uncounted_when_peer_leaves_live_state() {
        let peers = make_peer_states();
        let (addr, _rx) = add_live_peer(&peers, "127.0.0.1:1234");
        peers
            .update_bitfield(addr, full_bitfield(), TOTAL_PIECES)
            .unwrap();
        assert_eq!(live_seeders(&peers), (1, 1));

        peers.mark_peer_not_needed(addr).unwrap();
        assert_eq!(live_seeders(&peers), (0, 0));
    }

    #[test]
    fn seeders_are_counted_per_peer() {
        let peers = make_peer_states();
        let (a, _rx_a) = add_live_peer(&peers, "127.0.0.1:1234");
        let (b, _rx_b) = add_live_peer(&peers, "127.0.0.1:1235");

        peers
            .update_bitfield(a, full_bitfield(), TOTAL_PIECES)
            .unwrap();
        peers
            .update_bitfield(b, empty_bitfield(), TOTAL_PIECES)
            .unwrap();
        assert_eq!(live_seeders(&peers), (1, 1));

        peers
            .update_bitfield(b, full_bitfield(), TOTAL_PIECES)
            .unwrap();
        assert_eq!(live_seeders(&peers), (2, 2));

        peers.drop_peer(a).unwrap();
        assert_eq!(live_seeders(&peers), (1, 1));
    }

    fn bitfield_with(pieces: &[usize]) -> BF {
        let mut bf = empty_bitfield();
        for &p in pieces {
            bf.set(p, true);
        }
        bf
    }

    fn counts(peers: &PeerStates) -> Vec<u16> {
        peers
            .availability()
            .iter()
            .map(|a| a.load(Ordering::Relaxed))
            .collect()
    }

    fn have(peers: &PeerStates, addr: PeerHandle, piece: usize) {
        peers
            .with_live_mut(addr, "test", |live| {
                // As on_have does for a peer that sent no bitfield.
                if live.bitfield.is_empty() {
                    live.bitfield = empty_bitfield();
                }
                peers.on_live_have(live, piece)
            })
            .unwrap()
            .unwrap();
    }

    #[test]
    fn availability_counts_bitfields_and_haves() {
        let peers = make_peer_states();
        let (a, _rx_a) = add_live_peer(&peers, "127.0.0.1:1234");
        let (b, _rx_b) = add_live_peer(&peers, "127.0.0.1:1235");
        assert_eq!(counts(&peers), [0; TOTAL_PIECES]);

        peers
            .update_bitfield(a, bitfield_with(&[0, 1, 2]), TOTAL_PIECES)
            .unwrap();
        peers
            .update_bitfield(b, bitfield_with(&[2, 3]), TOTAL_PIECES)
            .unwrap();
        assert_eq!(counts(&peers), [1, 1, 2, 1, 0, 0, 0, 0]);

        // A Have counts once; a repeated Have, or one for a piece already in the
        // bitfield, doesn't count again.
        have(&peers, a, 5);
        have(&peers, a, 5);
        have(&peers, b, 2);
        assert_eq!(counts(&peers), [1, 1, 2, 1, 0, 1, 0, 0]);

        // A second bitfield replaces the first rather than adding to it.
        peers
            .update_bitfield(b, bitfield_with(&[7]), TOTAL_PIECES)
            .unwrap();
        assert_eq!(counts(&peers), [1, 1, 1, 0, 0, 1, 0, 1]);
    }

    #[test]
    fn availability_ignores_bits_past_last_piece() {
        // 8 bits in the bitfield byte, but only 6 pieces.
        let peers = PeerStates::new(Default::default(), 6);
        let (a, _rx) = add_live_peer(&peers, "127.0.0.1:1234");
        peers.update_bitfield(a, full_bitfield(), 6).unwrap();
        have(&peers, a, 7);
        assert_eq!(counts(&peers), [1; 6]);
        peers.drop_peer(a).unwrap();
        assert_eq!(counts(&peers), [0; 6]);
    }

    #[test]
    fn availability_returns_to_zero_when_peers_leave() {
        let peers = make_peer_states();
        let (a, _rx_a) = add_live_peer(&peers, "127.0.0.1:1234");
        let (b, _rx_b) = add_live_peer(&peers, "127.0.0.1:1235");
        let (c, _rx_c) = add_live_peer(&peers, "127.0.0.1:1236");
        let (d, _rx_d) = add_live_peer(&peers, "127.0.0.1:1237");
        for p in [a, b, c, d] {
            peers
                .update_bitfield(p, full_bitfield(), TOTAL_PIECES)
                .unwrap();
        }
        have(&peers, a, 3);
        assert_eq!(counts(&peers), [4; TOTAL_PIECES]);

        // Each way a peer leaves the live state: dies (what on_peer_died does),
        // isn't needed, is dropped from the table, or the torrent goes away.
        peers.with_peer_mut(a, "test", |p| {
            p.take_state(&peers);
            p.set_state(PeerState::Dead, &peers);
        });
        assert_eq!(counts(&peers), [3; TOTAL_PIECES]);
        peers.mark_peer_not_needed(b).unwrap();
        assert_eq!(counts(&peers), [2; TOTAL_PIECES]);
        peers.drop_peer(c).unwrap();
        assert_eq!(counts(&peers), [1; TOTAL_PIECES]);

        // Leaving twice (dead peer marked not needed, then dropped) changes nothing.
        peers.mark_peer_not_needed(a).unwrap();
        peers.drop_peer(a).unwrap();
        assert_eq!(counts(&peers), [1; TOTAL_PIECES]);

        // Reconnecting starts from an empty bitfield.
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        peers
            .with_peer_mut(b, "test", |p| {
                p.incoming_connection(Id20::default(), tx, &peers, ConnectionKind::Tcp)
            })
            .unwrap()
            .unwrap();
        assert_eq!(counts(&peers), [1; TOTAL_PIECES]);
        have(&peers, b, 0);
        assert_eq!(counts(&peers), [2, 1, 1, 1, 1, 1, 1, 1]);

        // Dropping the table (pause / torrent removed) destroys the rest; Drop
        // debug-asserts that every count is back to 0.
        drop(peers);
        let _ = d;
    }
}
