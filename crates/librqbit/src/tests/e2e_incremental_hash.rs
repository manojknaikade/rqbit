// Loopback download checking that pieces are verified from the hash computed while
// they arrive, without reading them back from disk.
//
// A seeder session serves a random torrent; a leecher downloads it into a storage
// that counts reads. With pieces arriving in order the leecher should verify almost
// every piece in memory and read next to nothing back.
//
// For a rough measurement, set HASH_E2E_MB, HASH_E2E_PIECE_KB and HASH_E2E_SEEDERS
// (more seeders mean steals, so the hit-rate assertion may fail) and run with
// --nocapture: the test prints the counters.
//
// A second test downloads from a good seeder and a faulty one that sometimes sends
// zeroes instead of data: corrupted pieces must be caught and downloaded again.

use std::{
    io::IoSlice,
    net::{Ipv4Addr, SocketAddr},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, bail};
use tokio::time::timeout;
use tracing::error_span;

use crate::{
    AddTorrentOptions, ConnectionOptions, ListenerMode, ListenerOptions, ManagedTorrentShared,
    Session, SessionOptions, TorrentMetadata, create_torrent,
    spawn_utils::BlockingSpawner,
    storage::{
        BoxStorageFactory, StorageFactory, StorageFactoryExt, TorrentStorage,
        filesystem::FilesystemStorageFactory,
    },
    tests::test_util::{
        TestPeerMetadata, create_default_random_dir_with_torrents, setup_test_logging,
    },
};

#[derive(Default)]
struct ReadCounts {
    preads: AtomicU64,
    pread_bytes: AtomicU64,
}

#[derive(Clone)]
struct CountingFactory {
    inner: FilesystemStorageFactory,
    counts: Arc<ReadCounts>,
}

struct CountingStorage<S> {
    inner: S,
    counts: Arc<ReadCounts>,
}

impl StorageFactory for CountingFactory {
    type Storage = CountingStorage<<FilesystemStorageFactory as StorageFactory>::Storage>;

    fn create(
        &self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<Self::Storage> {
        Ok(CountingStorage {
            inner: self.inner.create(shared, metadata)?,
            counts: self.counts.clone(),
        })
    }

    fn is_type_id(&self, type_id: std::any::TypeId) -> bool {
        self.inner.is_type_id(type_id)
    }

    fn clone_box(&self) -> BoxStorageFactory {
        self.clone().boxed()
    }
}

impl<S: TorrentStorage> TorrentStorage for CountingStorage<S> {
    fn init(
        &mut self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<()> {
        self.inner.init(shared, metadata)
    }

    fn pread_exact(&self, file_id: usize, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
        self.counts.preads.fetch_add(1, Ordering::Relaxed);
        self.counts
            .pread_bytes
            .fetch_add(buf.len() as u64, Ordering::Relaxed);
        self.inner.pread_exact(file_id, offset, buf)
    }

    fn pwrite_all(&self, file_id: usize, offset: u64, buf: &[u8]) -> anyhow::Result<()> {
        self.inner.pwrite_all(file_id, offset, buf)
    }

    fn pwrite_all_vectored(
        &self,
        file_id: usize,
        offset: u64,
        bufs: [IoSlice<'_>; 2],
    ) -> anyhow::Result<usize> {
        self.inner.pwrite_all_vectored(file_id, offset, bufs)
    }

    fn remove_file(&self, file_id: usize, filename: &Path) -> anyhow::Result<()> {
        self.inner.remove_file(file_id, filename)
    }

    fn remove_directory_if_empty(&self, path: &Path) -> anyhow::Result<()> {
        self.inner.remove_directory_if_empty(path)
    }

    fn ensure_file_length(&self, file_id: usize, length: u64) -> anyhow::Result<()> {
        self.inner.ensure_file_length(file_id, length)
    }

    fn take(&self) -> anyhow::Result<Box<dyn TorrentStorage>> {
        Ok(Box::new(CountingStorage {
            inner: self.inner.take()?,
            counts: self.counts.clone(),
        }))
    }

    fn on_piece_completed(
        &self,
        piece_index: librqbit_core::lengths::ValidPieceIndex,
    ) -> anyhow::Result<()> {
        self.inner.on_piece_completed(piece_index)
    }
}

fn env_or(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

async fn start_seeder(
    dir: &Path,
    torrent_bytes: bytes::Bytes,
    port: u16,
    id: usize,
    peer: &TestPeerMetadata,
) -> anyhow::Result<(Arc<Session>, SocketAddr)> {
    let session = Session::new_with_opts(
        dir.to_owned(),
        SessionOptions {
            dht: None,
            peer_id: Some(peer.as_peer_id()),
            listen: Some(ListenerOptions {
                mode: ListenerMode::TcpOnly,
                listen_addr: (Ipv4Addr::LOCALHOST, port).into(),
                ..Default::default()
            }),
            disable_local_service_discovery: true,
            root_span: Some(error_span!(parent: None, "seeder", id)),
            ..Default::default()
        },
    )
    .await?;
    let h = session
        .add_torrent(
            crate::AddTorrent::TorrentFileBytes(torrent_bytes),
            Some(AddTorrentOptions {
                overwrite: true,
                output_folder: Some(dir.to_str().unwrap().to_owned()),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("into_handle")?;
    timeout(Duration::from_secs(60), async {
        loop {
            let live = h.with_state(|s| match s {
                crate::ManagedTorrentState::Initializing(_) => Ok(false),
                crate::ManagedTorrentState::Live(l) if l.is_finished() => Ok(true),
                crate::ManagedTorrentState::Error(e) => bail!("seeder error: {e:#}"),
                _ => bail!("seeder in unexpected state"),
            })?;
            if live {
                return Ok::<_, anyhow::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .context("seeder didn't go live")??;
    let addr = session.listen_addr().context("listen_addr")?;
    Ok((session, addr))
}

struct Outcome {
    pieces: u32,
    piece_len: u32,
    stats: crate::piece_hasher::PieceHashStats,
    preads: u64,
    pread_bytes: u64,
}

async fn download(
    seeder_peers: &[TestPeerMetadata],
    base_port: u16,
    total_kb: usize,
    piece_len: u32,
) -> anyhow::Result<Outcome> {
    setup_test_logging();
    let num_files = 4;
    let src = create_default_random_dir_with_torrents(
        num_files,
        total_kb * 1024 / num_files,
        Some("rqbit_hash_e2e_src"),
    );
    let torrent = create_torrent(
        src.path(),
        crate::CreateTorrentOptions {
            piece_length: Some(piece_len),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await?;
    let torrent_bytes = torrent.as_bytes()?;

    let mut seeders = Vec::new();
    for (i, peer) in seeder_peers.iter().enumerate() {
        seeders.push(
            start_seeder(
                src.path(),
                torrent_bytes.clone(),
                base_port + i as u16,
                i,
                peer,
            )
            .await?,
        );
    }

    let root = tempfile::TempDir::with_prefix("rqbit_hash_e2e_dl")?;
    let counts = Arc::new(ReadCounts::default());
    let client = Session::new_with_opts(
        root.path().join("out"),
        SessionOptions {
            dht: None,
            listen: None,
            connect: Some(ConnectionOptions::default()),
            disable_local_service_discovery: true,
            root_span: Some(error_span!(parent: None, "client")),
            ..Default::default()
        },
    )
    .await?;
    let handle = client
        .add_torrent(
            crate::AddTorrent::TorrentFileBytes(torrent_bytes.clone()),
            Some(AddTorrentOptions {
                initial_peers: Some(seeders.iter().map(|(_, a)| *a).collect()),
                storage_factory: Some(
                    CountingFactory {
                        inner: FilesystemStorageFactory::default(),
                        counts: counts.clone(),
                    }
                    .boxed(),
                ),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("into_handle")?;

    // Reads before the download starts (initial check of empty files) don't count.
    timeout(Duration::from_secs(30), async {
        while handle.live().is_none() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .context("leecher didn't go live")?;
    let preads_before = counts.preads.load(Ordering::Relaxed);
    let bytes_before = counts.pread_bytes.load(Ordering::Relaxed);

    timeout(Duration::from_secs(120), handle.wait_until_completed())
        .await
        .context("download timed out")??;

    let live = handle.live().context("not live after completion")?;
    let stats = live.piece_hash_stats();
    let pieces = live.info().lengths().total_pieces();
    let outcome = Outcome {
        pieces,
        piece_len,
        stats,
        // Seeding to nobody: any read after going live is a hash read-back.
        preads: counts.preads.load(Ordering::Relaxed) - preads_before,
        pread_bytes: counts.pread_bytes.load(Ordering::Relaxed) - bytes_before,
    };
    println!(
        "incremental hash e2e: {} KiB, {} KiB pieces, {} pieces, {} seeder(s): {:?}, \
         preads {} ({:.2}/piece), pread bytes {}, preads incl. initial check {}",
        total_kb,
        piece_len / 1024,
        pieces,
        seeder_peers.len(),
        outcome.stats,
        outcome.preads,
        outcome.preads as f64 / pieces as f64,
        outcome.pread_bytes,
        counts.preads.load(Ordering::Relaxed)
    );

    // The data on disk must be the source data.
    for f in 0..num_files {
        let name = format!("{f}.data");
        let a = std::fs::read(src.path().join(&name))?;
        let dl_dir = root
            .path()
            .join("out")
            .join(src.path().file_name().unwrap());
        let b = std::fs::read(dl_dir.join(&name))
            .with_context(|| format!("reading downloaded {name}"))?;
        assert!(a == b, "{name} differs from the source");
    }

    drop(live);
    client.stop().await;
    for (s, _) in seeders {
        s.stop().await;
    }
    Ok(outcome)
}

#[tokio::test(flavor = "multi_thread")]
async fn test_e2e_incremental_hash_in_order() {
    let seeders: Vec<_> = (0..env_or("HASH_E2E_SEEDERS", 1))
        .map(|_| TestPeerMetadata::good())
        .collect();
    let o = download(
        &seeders,
        15190,
        env_or("HASH_E2E_MB", 16) * 1024,
        env_or("HASH_E2E_PIECE_KB", 256) as u32 * 1024,
    )
    .await
    .unwrap();
    let s = o.stats;
    assert_eq!(
        s.hits + s.fallbacks + s.memory_mismatches,
        o.pieces as u64,
        "every piece checked once: {s:?}"
    );
    assert_eq!(s.memory_mismatches, 0, "a good seeder sends good data");
    assert!(
        s.hits * 10 >= o.pieces as u64 * 9,
        "a single in-order seeder should give >=90% in-memory hits: {s:?}"
    );
    // Only fallbacks read the piece back, at most one read per MiB.
    let reads_per_piece = (o.piece_len as u64).div_ceil(1 << 20);
    assert!(
        o.preads <= s.fallbacks * reads_per_piece,
        "{} reads for {} fallbacks",
        o.preads,
        s.fallbacks
    );
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "slow (30-45s): reconnect backoff after each bad piece is 10s"]
async fn test_e2e_incremental_hash_rejects_corrupt_pieces() {
    // An odd server_id makes the seeder send zeroes for ~5% of chunks (and drop
    // the connection on ~5% of requests); see TestPeerMetadata. With only faulty
    // seeders the bad chunks can't be replaced by a good seeder's copy first.
    let seeders: Vec<_> = (1..16u8)
        .step_by(2)
        .map(|server_id| TestPeerMetadata {
            server_id,
            max_random_sleep_ms: 0,
        })
        .collect();
    assert!(seeders.iter().all(|p| p.bad_data_probability() > 0.0));
    // Every bad piece (and ~5% of requests) disconnects its peer for at least
    // 10s of backoff, so use 8 seeders to keep some connected. Two-chunk pieces
    // fail ~10% of the time; 64 of them make at least one bad piece near certain.
    // download() checks the result equals the source.
    let o = download(&seeders, 15200, 2048, 32 * 1024).await.unwrap();
    let s = o.stats;
    assert!(
        s.memory_mismatches > 0,
        "the faulty seeder should have sent at least one bad piece: {s:?}"
    );
    // Every piece passes once; each rejected attempt adds a mismatch or fallback.
    assert!(
        s.hits + s.fallbacks + s.memory_mismatches > o.pieces as u64,
        "rejected pieces should be downloaded again: {s:?}"
    );
}
