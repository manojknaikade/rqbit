//! Loopback download benchmark.
//!
//! `seed` makes a torrent from a directory and serves it from N sessions on
//! 127.0.0.1:P..P+N. `leech` downloads it with one session and prints wall time,
//! throughput, storage call counts and how often the blocking-permit semaphore ran dry.
//!
//! See `bench/run.sh` at the repo root for how it is driven.

use std::{
    io::IoSlice,
    net::{Ipv4Addr, SocketAddr},
    num::NonZeroU32,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

use anyhow::{Context, bail};
use bytes::Bytes;
use clap::{Parser, Subcommand};
use librqbit::{
    AddTorrent, AddTorrentOptions, CreateTorrentOptions, ListenerMode, ListenerOptions,
    ManagedTorrentShared, Session, SessionOptions, TorrentMetadata, create_torrent,
    limits::LimitsConfig,
    spawn_utils::BlockingSpawner,
    storage::{
        BoxStorageFactory, StorageFactory, StorageFactoryExt, TorrentStorage,
        filesystem::FilesystemStorageFactory,
    },
};
use librqbit_core::lengths::ValidPieceIndex;
use tracing::{error_span, info};

#[derive(Parser)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Create a torrent from a directory and serve it from N sessions.
    Seed {
        /// A file, or a directory whose files make up the torrent.
        #[arg(long)]
        data: PathBuf,
        /// Where to write the .torrent file.
        #[arg(long)]
        torrent_out: PathBuf,
        #[arg(long, default_value_t = 256 * 1024)]
        piece_length: u32,
        /// Number of seeding sessions.
        #[arg(long, default_value_t = 4)]
        sessions: u16,
        /// First listen port; sessions use port..port+sessions.
        #[arg(long, default_value_t = 16100)]
        port: u16,
        /// Upload limit per session, bytes per second.
        #[arg(long)]
        upload_limit: Option<NonZeroU32>,
    },
    /// Download the torrent from the seeders and report numbers.
    Leech {
        #[arg(long)]
        torrent: PathBuf,
        /// Output directory. Must not hold the torrent's files yet.
        #[arg(long)]
        out: PathBuf,
        /// Seeder base port and count (as given to `seed`).
        #[arg(long, default_value_t = 16100)]
        seed_port: u16,
        #[arg(long, default_value_t = 4)]
        seed_sessions: u16,
        /// Extra peers to connect to, e.g. other leechers: 127.0.0.1:16200,127.0.0.1:16201
        #[arg(long, value_delimiter = ',')]
        peers: Vec<SocketAddr>,
        /// Listen on 127.0.0.1:PORT so other leechers can connect to us.
        #[arg(long)]
        listen_port: Option<u16>,
        /// Download pieces in random order (`update_random_order(Some(vec![]))`).
        #[arg(long)]
        random_order: bool,
        /// Blocking permits (`SessionOptions::runtime_worker_threads`). Library default is 8.
        #[arg(long)]
        blocking: Option<usize>,
        /// Upload limit for this leecher, bytes per second.
        #[arg(long)]
        upload_limit: Option<NonZeroU32>,
        /// Keep seeding this many seconds after finishing (for swarms of leechers).
        #[arg(long, default_value_t = 0)]
        linger_secs: u64,
        /// Give up after this many seconds.
        #[arg(long, default_value_t = 1800)]
        timeout_secs: u64,
    },
}

#[derive(Default)]
struct Counters {
    pread_n: AtomicU64,
    pread_bytes: AtomicU64,
    pwrite_n: AtomicU64,
    pwrite_bytes: AtomicU64,
}

#[derive(Clone)]
struct CountingFactory {
    inner: FilesystemStorageFactory,
    counters: Arc<Counters>,
}

impl StorageFactory for CountingFactory {
    type Storage = CountingStorage;

    fn create(
        &self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<Self::Storage> {
        Ok(CountingStorage {
            inner: Box::new(self.inner.create(shared, metadata)?),
            counters: self.counters.clone(),
        })
    }

    fn is_type_id(&self, type_id: std::any::TypeId) -> bool {
        self.inner.is_type_id(type_id)
    }

    fn clone_box(&self) -> BoxStorageFactory {
        self.clone().boxed()
    }
}

struct CountingStorage {
    inner: Box<dyn TorrentStorage>,
    counters: Arc<Counters>,
}

impl TorrentStorage for CountingStorage {
    fn init(
        &mut self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<()> {
        self.inner.init(shared, metadata)
    }

    fn pread_exact(&self, file_id: usize, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
        self.counters.pread_n.fetch_add(1, Relaxed);
        self.counters
            .pread_bytes
            .fetch_add(buf.len() as u64, Relaxed);
        self.inner.pread_exact(file_id, offset, buf)
    }

    fn pwrite_all(&self, file_id: usize, offset: u64, buf: &[u8]) -> anyhow::Result<()> {
        self.counters.pwrite_n.fetch_add(1, Relaxed);
        self.counters
            .pwrite_bytes
            .fetch_add(buf.len() as u64, Relaxed);
        self.inner.pwrite_all(file_id, offset, buf)
    }

    fn pwrite_all_vectored(
        &self,
        file_id: usize,
        offset: u64,
        bufs: [IoSlice<'_>; 2],
    ) -> anyhow::Result<usize> {
        self.counters.pwrite_n.fetch_add(1, Relaxed);
        let len: usize = bufs.iter().map(|b| b.len()).sum();
        self.counters.pwrite_bytes.fetch_add(len as u64, Relaxed);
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
            counters: self.counters.clone(),
        }))
    }

    fn on_piece_completed(&self, piece_index: ValidPieceIndex) -> anyhow::Result<()> {
        self.inner.on_piece_completed(piece_index)
    }
}

fn listen(port: u16) -> ListenerOptions {
    ListenerOptions {
        mode: ListenerMode::TcpOnly,
        listen_addr: (Ipv4Addr::LOCALHOST, port).into(),
        ipv4_only: true,
        ..Default::default()
    }
}

async fn seed(
    data: PathBuf,
    torrent_out: PathBuf,
    piece_length: u32,
    sessions: u16,
    port: u16,
    upload_limit: Option<NonZeroU32>,
) -> anyhow::Result<()> {
    let data = data.canonicalize().context("data dir")?;
    let t0 = Instant::now();
    let torrent = create_torrent(
        &data,
        CreateTorrentOptions {
            piece_length: Some(piece_length),
            ..Default::default()
        },
        &BlockingSpawner::new(4),
    )
    .await
    .context("create_torrent")?;
    let bytes = torrent.as_bytes()?;
    std::fs::write(&torrent_out, &bytes).context("writing .torrent")?;
    eprintln!(
        "created {} ({} bytes) in {:.1?}",
        torrent_out.display(),
        bytes.len(),
        t0.elapsed()
    );

    // A directory torrent is served from the directory itself, a single file from its parent.
    let output_folder = torrent.output_folder.clone();

    let mut handles = Vec::new();
    for i in 0..sessions {
        let bytes = bytes.clone();
        let output_folder = output_folder.clone();
        handles.push(tokio::spawn(async move {
            let session = Session::new_with_opts(
                output_folder.clone(),
                SessionOptions {
                    dht: None,
                    persistence: None,
                    listen: Some(listen(port + i)),
                    disable_local_service_discovery: true,
                    ratelimits: LimitsConfig {
                        upload_bps: upload_limit,
                        download_bps: None,
                    },
                    root_span: Some(error_span!(parent: None, "seed", id = i)),
                    ..Default::default()
                },
            )
            .await
            .context("session")?;
            let h = session
                .add_torrent(
                    AddTorrent::TorrentFileBytes(bytes),
                    Some(AddTorrentOptions {
                        overwrite: true,
                        output_folder: Some(output_folder.to_string_lossy().into_owned()),
                        ..Default::default()
                    }),
                )
                .await?
                .into_handle()
                .context("no handle")?;
            h.wait_until_initialized().await?;
            if !h.stats().finished {
                bail!("seed session {i} is not finished after checking: wrong data dir?");
            }
            Ok::<_, anyhow::Error>(session)
        }));
    }
    let mut sessions_alive = Vec::new();
    for h in handles {
        sessions_alive.push(h.await??);
    }
    // Ready marker for bench/run.sh.
    println!(
        "SEED_READY port={port} sessions={sessions} after={:.1}s",
        t0.elapsed().as_secs_f64()
    );
    // Serve until killed.
    std::future::pending::<()>().await;
    drop(sessions_alive);
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn leech(
    torrent: PathBuf,
    out: PathBuf,
    seed_port: u16,
    seed_sessions: u16,
    peers: Vec<SocketAddr>,
    listen_port: Option<u16>,
    random_order: bool,
    blocking: Option<usize>,
    upload_limit: Option<NonZeroU32>,
    linger_secs: u64,
    timeout_secs: u64,
) -> anyhow::Result<()> {
    let bytes = Bytes::from(std::fs::read(&torrent).context("reading .torrent")?);
    std::fs::create_dir_all(&out)?;
    let counters = Arc::new(Counters::default());
    let session = Session::new_with_opts(
        out.clone(),
        SessionOptions {
            dht: None,
            persistence: None,
            listen: listen_port.map(listen),
            disable_local_service_discovery: true,
            runtime_worker_threads: blocking,
            ratelimits: LimitsConfig {
                upload_bps: upload_limit,
                download_bps: None,
            },
            default_storage_factory: Some(
                CountingFactory {
                    inner: FilesystemStorageFactory::default(),
                    counters: counters.clone(),
                }
                .boxed(),
            ),
            ..Default::default()
        },
    )
    .await?;

    let mut initial_peers: Vec<SocketAddr> = (0..seed_sessions)
        .map(|i| (Ipv4Addr::LOCALHOST, seed_port + i).into())
        .collect();
    initial_peers.extend(peers);

    let handle = session
        .add_torrent(
            AddTorrent::TorrentFileBytes(bytes),
            Some(AddTorrentOptions {
                paused: true,
                initial_peers: Some(initial_peers),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("no handle")?;
    handle.wait_until_initialized().await?;
    if random_order {
        handle.update_random_order(Some(Vec::new()));
    }
    let total = handle.stats().total_bytes;

    // Sample the blocking permits every 10 ms from a plain thread, so tokio
    // scheduling doesn't skew the samples.
    let semaphore = session.blocking_spawner().semaphore();
    let permits = blocking.unwrap_or(8);
    let stop = Arc::new(AtomicBool::new(false));
    let sampler = {
        let stop = stop.clone();
        std::thread::spawn(move || {
            let (mut samples, mut zero, mut busy_sum) = (0u64, 0u64, 0u64);
            while !stop.load(Relaxed) {
                let avail = semaphore.available_permits();
                samples += 1;
                if avail == 0 {
                    zero += 1;
                }
                busy_sum += permits.saturating_sub(avail) as u64;
                std::thread::sleep(Duration::from_millis(10));
            }
            (samples, zero, busy_sum)
        })
    };

    let t0 = Instant::now();
    session.unpause(&handle).await?;
    tokio::time::timeout(
        Duration::from_secs(timeout_secs),
        handle.wait_until_completed(),
    )
    .await
    .context("timed out")??;
    let wall = t0.elapsed().as_secs_f64();
    stop.store(true, Relaxed);
    let (samples, zero, busy_sum) = sampler.join().unwrap();

    let c = &counters;
    println!(
        "RESULT wall_s={:.3} mb_s={:.1} bytes={} pread_n={} pread_bytes={} pwrite_n={} pwrite_bytes={} \
         permits={} samples={} zero_permit_samples={} zero_permit_pct={:.2} avg_busy_permits={:.3} random={}",
        wall,
        total as f64 / wall / 1e6,
        total,
        c.pread_n.load(Relaxed),
        c.pread_bytes.load(Relaxed),
        c.pwrite_n.load(Relaxed),
        c.pwrite_bytes.load(Relaxed),
        permits,
        samples,
        zero,
        if samples > 0 {
            zero as f64 * 100.0 / samples as f64
        } else {
            0.0
        },
        if samples > 0 {
            busy_sum as f64 / samples as f64
        } else {
            0.0
        },
        random_order,
    );

    if linger_secs > 0 {
        info!(linger_secs, "lingering to seed");
        tokio::time::sleep(Duration::from_secs(linger_secs)).await;
    }
    session.stop().await;
    Ok(())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_writer(std::io::stderr)
        .init();
    match librqbit::try_increase_nofile_limit() {
        Ok(_) => {}
        Err(e) => eprintln!("could not raise nofile limit: {e:#}"),
    }
    match Cli::parse().cmd {
        Cmd::Seed {
            data,
            torrent_out,
            piece_length,
            sessions,
            port,
            upload_limit,
        } => {
            seed(
                data,
                torrent_out,
                piece_length,
                sessions,
                port,
                upload_limit,
            )
            .await
        }
        Cmd::Leech {
            torrent,
            out,
            seed_port,
            seed_sessions,
            peers,
            listen_port,
            random_order,
            blocking,
            upload_limit,
            linger_secs,
            timeout_secs,
        } => {
            leech(
                torrent,
                out,
                seed_port,
                seed_sessions,
                peers,
                listen_port,
                random_order,
                blocking,
                upload_limit,
                linger_secs,
                timeout_secs,
            )
            .await
        }
    }
}
