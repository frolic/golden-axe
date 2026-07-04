use deadpool_postgres::Pool;
use handlebars::{self, Handlebars};
use itertools::Itertools;
use shared::jrpc;
use std::{
    collections::hash_map::DefaultHasher,
    collections::HashMap,
    fmt,
    hash::{Hash, Hasher},
    sync::atomic::{AtomicU64, Ordering},
    sync::Arc,
};
use time::OffsetDateTime;
use tokio::task::JoinHandle;
use url::Url;

use alloy::primitives::{BlockHash, FixedBytes, U16, U256, U64};
use eyre::{eyre, Context, Result};
use futures::pin_mut;
use tokio_postgres::{binary_copy::BinaryCopyInWriter, Transaction};

use crate::{api, broadcast, handler::BlockHandler};

#[derive(Debug)]
pub enum Error {
    Wait,
    Retry(String),
    Fatal(eyre::Report),
}

impl From<eyre::Report> for Error {
    fn from(err: eyre::Report) -> Self {
        Self::Fatal(err)
    }
}

impl From<jrpc::Error> for Error {
    fn from(err: jrpc::Error) -> Self {
        if err.message == "no result" {
            Self::Wait
        } else {
            Self::Retry(format!("jrpc error {err:?}"))
        }
    }
}

impl From<tokio_postgres::Error> for Error {
    fn from(err: tokio_postgres::Error) -> Self {
        Self::Fatal(eyre!("database-error={}", err.to_string()))
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct RemoteConfig {
    pub enabled: bool,
    pub chain: u64,
    pub url: Url,
    pub start_block: Option<i64>,
    pub batch_size: u16,
    pub concurrency: u16,
    pub poll_interval_ms: u32,
    /// Flashblocks preconfirmation overlay: a WebSocket RPC with the
    /// flashblocks `pendingLogs` subscription (e.g. Alchemy Base). Setting
    /// this enables the overlay; pushed logs feed the handler's `on_pending`
    /// at flashblock cadence. None disables the overlay entirely.
    pub pending_ws_url: Option<Url>,
    /// Optional address filter for the overlay (e.g. one MUD world).
    pub pending_address: Option<FixedBytes<20>>,
}

impl fmt::Display for RemoteConfig {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "RemoteConfig({}, {}, enabled={})",
            self.chain, self.url, self.enabled
        )
    }
}

impl RemoteConfig {
    pub async fn load(pool: &Pool) -> Result<Vec<RemoteConfig>> {
        Ok(pool
            .get()
            .await?
            .query(
                "select enabled, chain, url, start_block, batch_size, concurrency, poll_interval_ms from config",
                &[],
            )
            .await?
            .iter()
            .map(|row| RemoteConfig {
                enabled: row.get("enabled"),
                chain: row.get::<&str, U64>("chain").to(),
                url: row
                    .get::<&str, String>("url")
                    .parse()
                    .expect("unable to parse url"),
                start_block: row.get("start_block"),
                batch_size: row.get::<&str, U16>("batch_size").to(),
                concurrency: row.get::<&str, U16>("concurrency").to(),
                poll_interval_ms: row.get::<&str, i32>("poll_interval_ms") as u32,
                // pending overlay is opt-in via code config, not the config table
                pending_ws_url: None,
                pending_address: None,
            })
            .collect_vec())
    }
}

pub async fn test(url: &str, chain: u64) -> Result<(), shared::Error> {
    let parsed: Url = url.parse().wrap_err("unable to parse rpc url")?;
    let jrpc_client = jrpc::Client::new(parsed.as_str());
    match jrpc_client.chain_id().await {
        Err(e) => Err(shared::Error::User(format!("rpc error {e}"))),
        Ok(resp) if resp.to::<u64>() == chain => Ok(()),
        Ok(id) => Err(shared::Error::User(format!(
            "expected chain {chain} got {id}",
        ))),
    }
}

pub async fn run(config: api::Config) {
    let mut table: HashMap<RemoteConfig, JoinHandle<()>> = HashMap::new();
    loop {
        let remotes = RemoteConfig::load(&config.fe_pool)
            .await
            .unwrap_or_else(|e| {
                tracing::error!("loading remote config {}", e);
                vec![]
            })
            .into_iter()
            .filter(|rc| rc.enabled)
            .collect_vec();
        for remote in remotes.iter() {
            if !table.contains_key(remote) {
                let (conf, be_pool, broadcaster) = (
                    remote.clone(),
                    config.be_pool.clone(),
                    config.broadcaster.clone(),
                );
                table.insert(
                    conf.clone(),
                    tokio::spawn(
                        async move { Downloader::new(conf, be_pool, broadcaster).run().await },
                    ),
                );
            }
        }
        for key in table.keys().cloned().collect_vec() {
            if let Some(handle) = table.get_mut(&key) {
                if !remotes.iter().any(|rc| rc.eq(&key)) {
                    tracing::error!("aborting {}", key);
                    handle.abort();
                }
                if handle.is_finished() {
                    match handle.await {
                        Ok(_) => tracing::info!("finished {}", key),
                        Err(e) => tracing::error!("{} {:?}", key, e),
                    }
                    table.remove(&key);
                }
            }
        }
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    }
}

/// Watermark/head shared between the sealed sync loop (writer) and the pending
/// overlay (reader): the overlay stream only runs when canonical is tailing
/// (near the sealed head), and anchors its log range at the watermark.
struct SyncState {
    /// Last block committed to canonical tables (0 = not yet synced).
    watermark: AtomicU64,
    /// Latest sealed block seen on the chain (0 = unknown).
    head: AtomicU64,
}

pub struct Downloader {
    pub chain: api::Chain,
    pub batch_size: u16,
    pub concurrency: u16,
    pub start_block: Option<i64>,
    pub poll_interval_ms: u32,
    pub pending_ws_url: Option<Url>,
    pub pending_address: Option<FixedBytes<20>>,

    be_pool: Pool,
    jrpc_client: Arc<jrpc::Client>,
    broadcaster: Arc<broadcast::Channel>,
    partition_max_block: Option<u64>,
    handler: Option<Arc<dyn BlockHandler>>,
    sync_state: Arc<SyncState>,
}

impl Downloader {
    pub fn new(
        config: RemoteConfig,
        be_pool: Pool,
        broadcaster: Arc<broadcast::Channel>,
    ) -> Downloader {
        let jrpc_client = Arc::new(jrpc::Client::new(config.url.as_ref()));
        Downloader {
            chain: config.chain.into(),
            batch_size: config.batch_size,
            concurrency: config.concurrency,
            start_block: config.start_block,
            poll_interval_ms: config.poll_interval_ms,
            pending_ws_url: config.pending_ws_url,
            pending_address: config.pending_address,
            be_pool,
            jrpc_client,
            broadcaster,
            partition_max_block: None,
            handler: None,
            sync_state: Arc::new(SyncState {
                watermark: AtomicU64::new(0),
                head: AtomicU64::new(0),
            }),
        }
    }

    /// Attach a handler that derives additional state from each synced batch,
    /// run inside the same transaction as the blocks/txs/logs writes.
    pub fn with_handler(mut self, handler: Arc<dyn BlockHandler>) -> Downloader {
        self.handler = Some(handler);
        self
    }

    async fn init_blocks(&mut self) -> Result<(), Error> {
        if !self
            .be_pool
            .get()
            .await
            .wrap_err("getting pg")?
            .query(
                "select true from blocks where chain = $1 limit 1",
                &[&self.chain],
            )
            .await
            .expect("unable to query for latest block")
            .is_empty()
        {
            return Ok(());
        }
        let block = match self.start_block {
            Some(n) => self.jrpc_client.block(format!("0x{:x}", n)).await?,
            None => self.jrpc_client.block("latest".to_string()).await?,
        };
        tracing::info!("initializing blocks table at: {}", block.number);
        let mut pg = self.be_pool.get().await.wrap_err("getting pg")?;
        let pgtx = pg.transaction().await?;
        self.partition_max_block = setup_tables(
            &pgtx,
            self.chain.0,
            block.number.to(),
            self.partition_max_block,
        )
        .await
        .expect("setting up table for initial block");
        copy_blocks(&pgtx, self.chain, &[block]).await?;
        pgtx.commit().await?;
        Ok(())
    }

    #[tracing::instrument(skip_all fields(event, chain = self.chain.0))]
    pub async fn run(mut self) {
        if let Err(e) = self.init_blocks().await {
            tracing::error!("init {:?}", e);
            return;
        }
        // Flashblocks preconfirmation overlay: a sibling stream that feeds
        // the handler's on_pending. Soft path — errors are logged, never
        // fatal.
        if let (Some(ws_url), Some(handler)) = (self.pending_ws_url.clone(), self.handler.clone())
        {
            tokio::spawn(pending_ws(
                ws_url,
                self.be_pool.clone(),
                handler,
                self.broadcaster.clone(),
                self.sync_state.clone(),
                self.chain.0,
                self.pending_address,
            ));
        }
        let mut batch_size = self.batch_size;
        loop {
            match self.download(batch_size).await {
                Err(Error::Wait) => {
                    tokio::time::sleep(std::time::Duration::from_millis(
                        self.poll_interval_ms as u64,
                    ))
                    .await;
                }
                Err(Error::Retry(err)) => {
                    batch_size = std::cmp::max(1, batch_size / 10);
                    tracing::error!("downloading error: {}", err);
                    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                }
                Err(Error::Fatal(err)) => {
                    batch_size = std::cmp::max(1, batch_size / 10);
                    tracing::error!("fatal downloading error: {}", err);
                    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                }
                Ok(last) => {
                    self.broadcaster.update(self.chain.0);
                    let _ = self.broadcaster.json_updates.send(serde_json::json!({
                        "new_block": "local",
                        "chain": self.chain.0,
                        "num": last,
                    }));
                    batch_size = self.batch_size
                }
            }
        }
    }

    async fn delete_after(&self, n: u64) -> Result<(), Error> {
        let mut pg = self.be_pool.get().await.wrap_err("pg pool")?;
        let pgtx = pg.transaction().await?;
        pgtx.execute(
            "delete from blocks where chain = $1 and num >= $2",
            &[&self.chain, &U64::from(n)],
        )
        .await?;
        pgtx.execute(
            "delete from logs where chain = $1 and block_num >= $2",
            &[&self.chain, &U64::from(n)],
        )
        .await?;
        pgtx.execute(
            "delete from txs where chain = $1 and block_num >= $2",
            &[&self.chain, &U64::from(n)],
        )
        .await?;
        // Revert derived state for the reorged range in the same transaction.
        if let Some(handler) = &self.handler {
            handler.on_rollback(&pgtx, self.chain.0, n).await?;
        }
        pgtx.commit().await.wrap_err("unable to commit tx")?;
        Ok(())
    }

    /*
    Request remote latest n and local latest k.
    If k == n-1 we simply can download logs for block n-1
    If k <  n-2 we will make n-1-k requests to download n-1-k blocks
    and another request to download n-1-k logs.

    After downloading n-k blocks/logs we check n's parent hash with k's hash.
    If the hashes aren't equal we delete k's block/logs
    and start the process over again.

    If the hashes match, we copy blocks, transactions, and logs into their tables
    */
    #[tracing::instrument(level="info" skip_all, fields(from, to, blocks, txs, logs))]
    async fn download(&mut self, batch_size: u16) -> Result<u64, Error> {
        let latest = self.jrpc_client.block("latest".to_string()).await?;
        let _ = self.broadcaster.json_updates.send(serde_json::json!({
            "new_block": "remote",
            "chain": self.chain.0,
            "num": latest.number.to::<u64>(),
        }));
        let (local_num, local_hash) = self.local_latest().await?;
        // keep the pending overlay's watermark/head guard current
        self.sync_state
            .head
            .store(latest.number.to(), Ordering::Relaxed);
        self.sync_state.watermark.store(local_num, Ordering::Relaxed);
        if local_num >= latest.number.to() {
            return Err(Error::Wait);
        }

        let delta = latest.number.to::<u64>() - local_num;
        let (from, to) = (local_num + 1, local_num + delta.min(batch_size as u64));
        {
            let mut pg = self.be_pool.get().await.wrap_err("pg pool")?;
            let pgtx = pg.transaction().await?;
            self.partition_max_block =
                setup_tables(&pgtx, self.chain.0, to, self.partition_max_block).await?;
            pgtx.commit().await.wrap_err("unable to commit tx")?;
        }
        tracing::Span::current()
            .record("from", from)
            .record("to", to);
        let (blocks_res, logs_res) = tokio::join!(
            self.jrpc_client.blocks(from, to),
            self.jrpc_client.logs(from, to),
        );
        let (mut blocks, mut logs) = (blocks_res?, logs_res?);
        add_timestamp(&mut blocks, &mut logs);
        validate_blocks(from, to, &blocks)?;
        validate_logs(&blocks, &logs)?;
        let (first_block, last_block) = (blocks.first().unwrap(), blocks.last().unwrap());

        if first_block.parent_hash != local_hash {
            self.delete_after(local_num).await?;
            return Err(Error::Fatal(eyre!("reorg")));
        }
        let mut pg = self.be_pool.get().await.wrap_err("pg pool")?;
        let pgtx = pg.transaction().await?;
        // Derive handler state before copy_logs consumes `logs`, in the same
        // transaction so derived state commits atomically with the batch.
        if let Some(handler) = &self.handler {
            handler
                .on_block(&pgtx, self.chain.0, &blocks, &logs)
                .await?;
        }
        let num_logs = copy_logs(&pgtx, self.chain, logs).await?;
        let num_txs = copy_txs(&pgtx, self.chain, &blocks).await?;
        let num_blocks = copy_blocks(&pgtx, self.chain, &blocks).await?;
        pgtx.commit().await.wrap_err("unable to commit tx")?;
        tracing::Span::current()
            .record("blocks", num_blocks)
            .record("logs", num_logs)
            .record("txs", num_txs);
        Ok(last_block.number.to())
    }

    async fn local_latest(&self) -> Result<(u64, BlockHash), Error> {
        let pg = self.be_pool.get().await.wrap_err("pg pool")?;
        let q = "SELECT num, hash from blocks where chain = $1 order by num desc limit 1";
        let row = pg
            .query_one(q, &[&self.chain])
            .await
            .wrap_err("getting local latest")?;
        Ok((
            row.try_get::<&str, i64>("num")? as u64,
            row.try_get("hash")?,
        ))
    }
}

/// Only run the pending overlay when canonical is within this many blocks of
/// the sealed head (i.e. tailing, not backfilling).
const PENDING_MAX_LAG: u64 = 5;

/// Cadence of the overlay's full-truth getLogs refetch (also the first seed
/// after each connect). One cheap request every couple of seconds; the push
/// stream carries everything in between.
const PENDING_RECONCILE_MS: u64 = 2_000;

/// True while the sealed loop is tailing near the chain head — the only
/// regime where a pending overlay makes sense (during backfill it would
/// splice far-future logs onto ancient state).
fn pending_tailing(state: &SyncState) -> bool {
    let head = state.head.load(Ordering::Relaxed);
    let watermark = state.watermark.load(Ordering::Relaxed);
    watermark != 0 && head != 0 && head.saturating_sub(watermark) <= PENDING_MAX_LAG
}

/// Hash of one overlay input set anchored at the sealed watermark, for
/// skip-identical gating between ticks/events.
fn overlay_hash(watermark: u64, logs: &[jrpc::Log]) -> u64 {
    let mut hasher = DefaultHasher::new();
    watermark.hash(&mut hasher);
    for log in logs {
        (log.block_number, log.log_idx, log.tx_hash, &log.topics, &log.data).hash(&mut hasher);
    }
    hasher.finish()
}

/// Commit one overlay input set to the handler's `on_pending` in its own
/// transaction, then notify live-query subscribers. Re-reads the true
/// watermark INSIDE the transaction and drops logs canonical already owns:
/// between the fetch and here the sealed loop may have committed more blocks,
/// and re-applying their logs on a base that already includes them would
/// double-apply splices.
async fn apply_pending_overlay(
    pool: &Pool,
    handler: &Arc<dyn BlockHandler>,
    broadcaster: &Arc<broadcast::Channel>,
    chain: u64,
    head: u64,
    logs: &[jrpc::Log],
) -> Result<()> {
    let mut pg = pool.get().await.wrap_err("pg pool")?;
    let pgtx = pg.transaction().await?;
    let tx_watermark: i64 = pgtx
        .query_one(
            "select coalesce(max(num), 0)::int8 from blocks where chain = $1",
            &[&api::Chain(chain)],
        )
        .await?
        .get(0);
    let fresh: Vec<jrpc::Log> = logs
        .iter()
        .filter(|l| l.block_number.to::<u64>() > tx_watermark as u64)
        .cloned()
        .collect();
    let pending_block = fresh
        .iter()
        .map(|l| l.block_number.to::<u64>())
        .max()
        .unwrap_or(head + 1);
    handler.on_pending(&pgtx, chain, pending_block, &fresh).await?;
    pgtx.commit().await.wrap_err("committing pending overlay")?;
    // Wake the live queries NOW — without this, pending freshness would ride
    // the sealed loop's ~2s notification heartbeat and the push stream's
    // latency win would evaporate at the API boundary.
    let _ = broadcaster.json_updates.send(serde_json::json!({
        "new_block": "pending",
        "chain": chain,
        "num": pending_block,
    }));
    Ok(())
}

/// JSON-RPC id for the reconcile `eth_getLogs` requests we multiplex onto the
/// subscription socket (distinct from the subscribe request's id of 1).
const PENDING_GETLOGS_ID: u64 = 0xf0;

/// A frame read off the pending socket. The stream carries three kinds:
/// `eth_subscription` push notifications, our reconcile `eth_getLogs`
/// responses, and everything else (the subscribe ack, keep-alives).
enum PendingMessage {
    /// One preconfirmed log pushed by the `pendingLogs` subscription.
    Push(jrpc::Log),
    /// The full `[watermark+1 .. pending]` set from a reconcile response.
    Reconcile(Vec<jrpc::Log>),
    /// A reconcile `eth_getLogs` that came back as a JSON-RPC error (e.g. the
    /// provider rate-limiting); logged, overlay left as-is until the next tick.
    ReconcileError(String),
    Other,
}

/// Classify a text frame by JSON-RPC shape: `method: eth_subscription` is a
/// push, `id: PENDING_GETLOGS_ID` is a reconcile response (or its error),
/// anything else is ignored.
fn parse_pending_message(text: &str) -> PendingMessage {
    #[derive(serde::Deserialize)]
    struct Envelope {
        #[serde(default)]
        id: Option<u64>,
        #[serde(default)]
        method: Option<String>,
        #[serde(default)]
        params: Option<serde_json::Value>,
        #[serde(default)]
        result: Option<serde_json::Value>,
        #[serde(default)]
        error: Option<jrpc::Error>,
    }
    let Ok(envelope) = serde_json::from_str::<Envelope>(text) else {
        return PendingMessage::Other;
    };
    if envelope.method.as_deref() == Some("eth_subscription") {
        return match envelope
            .params
            .and_then(|params| params.get("result").cloned())
            .and_then(|result| serde_json::from_value::<jrpc::Log>(result).ok())
        {
            Some(log) => PendingMessage::Push(log),
            None => PendingMessage::Other,
        };
    }
    if envelope.id == Some(PENDING_GETLOGS_ID) {
        if let Some(error) = envelope.error {
            return PendingMessage::ReconcileError(error.to_string());
        }
        return match envelope
            .result
            .and_then(|result| serde_json::from_value::<Vec<jrpc::Log>>(result).ok())
        {
            Some(logs) => PendingMessage::Reconcile(logs),
            None => PendingMessage::Other,
        };
    }
    PendingMessage::Other
}

/// Flashblocks preconfirmation stream: `eth_subscribe("pendingLogs")` pushes
/// logs at flashblock cadence (~200ms). The subscription has no replay, so
/// each (re)connect seeds the overlay with one pending `eth_getLogs` request
/// — carried over the same socket — and that request re-runs at
/// PENDING_RECONCILE_MS as a reconcile pass to heal drift (dropped
/// flashblocks, missed messages). One transport, no HTTP. The handler always
/// receives the full `[watermark+1 .. pending]` set, hash-gated, in its own
/// transaction. Soft path: errors log, back off, reconnect.
#[allow(clippy::too_many_arguments)]
async fn pending_ws(
    ws_url: Url,
    pool: Pool,
    handler: Arc<dyn BlockHandler>,
    broadcaster: Arc<broadcast::Channel>,
    state: Arc<SyncState>,
    chain: u64,
    address: Option<FixedBytes<20>>,
) {
    tracing::info!(chain, ?address, "pending (flashblocks) stream started");
    loop {
        if let Err(err) =
            pending_ws_session(&ws_url, &pool, &handler, &broadcaster, &state, chain, address).await
        {
            tracing::warn!(chain, "pending stream: {err}");
        }
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    }
}

/// One connect-subscribe-consume session; returns Err when the socket needs
/// reestablishing.
#[allow(clippy::too_many_arguments)]
async fn pending_ws_session(
    ws_url: &Url,
    pool: &Pool,
    handler: &Arc<dyn BlockHandler>,
    broadcaster: &Arc<broadcast::Channel>,
    state: &Arc<SyncState>,
    chain: u64,
    address: Option<FixedBytes<20>>,
) -> Result<()> {
    use futures::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;

    let (mut socket, _) = tokio_tungstenite::connect_async(ws_url.as_str())
        .await
        .wrap_err("connecting pending stream")?;
    let mut filter = serde_json::json!({});
    if let Some(address) = address {
        filter["address"] = serde_json::json!(format!("{address}"));
    }
    let subscribe = serde_json::json!({
        "id": 1,
        "jsonrpc": "2.0",
        "method": "eth_subscribe",
        "params": ["pendingLogs", filter],
    });
    socket
        .send(Message::Text(subscribe.to_string()))
        .await
        .wrap_err("subscribing to pendingLogs")?;

    // (block, log index) → log: the accumulated overlay input. Removed logs
    // (flashblock reorgs) delete their entry; blocks the sealed loop owns are
    // pruned before each apply. The reconcile fetch REPLACES the whole map —
    // pushed logs only ever fill the gap between fetches.
    let mut overlay: std::collections::BTreeMap<(u64, u64), jrpc::Log> =
        std::collections::BTreeMap::new();
    let mut seeded = false;
    let mut last_hash: Option<u64> = None;
    let mut reconcile =
        tokio::time::interval(std::time::Duration::from_millis(PENDING_RECONCILE_MS));
    reconcile.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            _ = reconcile.tick() => {
                // Send a full-set getLogs over the socket; its response comes
                // back on the same stream (id PENDING_GETLOGS_ID) and replaces
                // the overlay. Nothing to apply until then.
                if !pending_tailing(state) {
                    continue;
                }
                let watermark = state.watermark.load(Ordering::Relaxed);
                let mut filter = serde_json::json!({
                    "fromBlock": format!("0x{:x}", watermark + 1),
                    "toBlock":   "pending",
                });
                if let Some(address) = address {
                    filter["address"] = serde_json::json!(format!("{address}"));
                }
                let request = serde_json::json!({
                    "id": PENDING_GETLOGS_ID,
                    "jsonrpc": "2.0",
                    "method": "eth_getLogs",
                    "params": [filter],
                });
                socket
                    .send(Message::Text(request.to_string()))
                    .await
                    .wrap_err("pending getLogs request")?;
                continue;
            }
            message = socket.next() => {
                let message = message.ok_or_else(|| eyre!("pending stream closed"))??;
                match message {
                    Message::Text(text) => match parse_pending_message(&text) {
                        PendingMessage::Push(log) => {
                            if address.is_some_and(|a| log.address != a) {
                                continue;
                            }
                            let key = (log.block_number.to::<u64>(), log.log_idx.to::<u64>());
                            if log.removed {
                                overlay.remove(&key);
                            } else {
                                overlay.insert(key, log);
                            }
                        }
                        PendingMessage::Reconcile(logs) => {
                            overlay = logs
                                .into_iter()
                                .filter(|l| !l.removed)
                                .filter(|l| address.is_none_or(|a| l.address == a))
                                .map(|l| ((l.block_number.to::<u64>(), l.log_idx.to::<u64>()), l))
                                .collect();
                            seeded = true;
                        }
                        PendingMessage::ReconcileError(err) => {
                            tracing::warn!(chain, "pending stream reconcile: {err}");
                            continue;
                        }
                        PendingMessage::Other => continue,
                    },
                    Message::Ping(payload) => {
                        socket.send(Message::Pong(payload)).await.wrap_err("pong")?;
                        continue;
                    }
                    Message::Close(_) => return Err(eyre!("server closed pending stream")),
                    _ => continue,
                }
                if !seeded || !pending_tailing(state) {
                    continue;
                }
            }
        }
        let head = state.head.load(Ordering::Relaxed);
        let watermark = state.watermark.load(Ordering::Relaxed);
        overlay.retain(|(block, _), _| *block > watermark);
        let logs: Vec<jrpc::Log> = overlay.values().cloned().collect();
        let hash = overlay_hash(watermark, &logs);
        if last_hash == Some(hash) {
            continue;
        }
        match apply_pending_overlay(pool, handler, broadcaster, chain, head, &logs).await {
            Ok(()) => last_hash = Some(hash),
            Err(err) => {
                tracing::warn!(chain, "pending stream apply: {err}");
                last_hash = None;
            }
        }
    }
}

pub async fn sync_one(
    pg: &mut tokio_postgres::Client,
    client: &jrpc::Client,
    chain: u64,
    n: u64,
) -> Result<u64, Error> {
    let mut blocks = client.blocks(n, n).await?;
    let mut logs = client.logs(n, n).await?;
    add_timestamp(&mut blocks, &mut logs);
    validate_blocks(n, n, &blocks)?;

    let pgtx = pg.transaction().await?;
    let num_logs = copy_logs(&pgtx, api::Chain(chain), logs).await?;
    pgtx.commit().await.wrap_err("unable to commit tx")?;
    Ok(num_logs)
}

fn validate_logs(blocks: &[jrpc::Block], logs: &[jrpc::Log]) -> Result<(), Error> {
    let mut logs_by_block: HashMap<U64, Vec<&jrpc::Log>> = HashMap::new();
    for log in logs {
        logs_by_block.entry(log.block_number).or_default().push(log);
    }
    for block in blocks {
        let has_logs = logs_by_block
            .get(&block.number)
            .is_some_and(|v| !v.is_empty());
        let has_bloom = block.logs_bloom != FixedBytes::<256>::ZERO;
        if !has_logs && has_bloom {
            return Err(Error::Fatal(eyre!("bloom without logs {}", block.number)));
        }
    }
    Ok(())
}

fn validate_blocks(from: u64, to: u64, blocks: &[jrpc::Block]) -> Result<(), Error> {
    if let Some(i) = blocks.first().map(|b| b.number.to::<u64>()) {
        if i != from {
            return Err(Error::Fatal(eyre!("want first block {} got {}", from, i)));
        }
    }
    if let Some(i) = blocks.last().map(|b| b.number.to::<u64>()) {
        if i != to {
            return Err(Error::Fatal(eyre!("want last block {} got {}", from, i)));
        }
    }
    for (prev, curr) in blocks.iter().zip(blocks.iter().skip(1)) {
        if curr.parent_hash != prev.hash {
            return Err(Error::Fatal(eyre!(
                "block {} has wrong parent_hash {} (expected {})",
                curr.number,
                curr.parent_hash,
                prev.hash
            )));
        }
    }
    Ok(())
}

//timescaledb
pub async fn setup_tables(
    pgtx: &Transaction<'_>,
    chain: u64,
    new_block: u64,
    partition_max_block: Option<u64>,
) -> Result<Option<u64>, Error> {
    const N: u64 = 2000000;
    let from = match partition_max_block {
        Some(max) if new_block < max + 1 => return Ok(partition_max_block),
        Some(max) => ((max + 1) / N) * N,
        None => (new_block / N) * N,
    };
    let to = from + N;
    let label = from / 1000000;
    let query = Handlebars::new()
        .render_template(
            "
            create table if not exists blocks_c{{chain}}
            partition of blocks
            for values in ({{chain}})
            partition by range (num);

            create table if not exists blocks_c{{chain}}_b{{label}}
            partition of blocks_c{{chain}}
            for values from ({{from}}) to ({{to}});

            create table if not exists txs_c{{chain}}
            partition of txs
            for values in ({{chain}})
            partition by range (block_num);

            create table if not exists txs_c{{chain}}_b{{label}}
            partition of txs_c{{chain}}
            for values from ({{from}}) to ({{to}});
            alter table txs_c{{chain}}_b{{label}} set (toast_tuple_target = 128);

            create table if not exists logs_c{{chain}}
            partition of logs
            for values in ({{chain}})
            partition by range (block_num);

            create table if not exists logs_c{{chain}}_b{{label}}
            partition of logs_c{{chain}}
            for values from ({{from}}) to ({{to}});
            alter table logs_c{{chain}}_b{{label}} set (toast_tuple_target = 128);
            ",
            &serde_json::json!({"chain": chain, "label": label, "from": from, "to": to,}),
        )
        .wrap_err("rendering sql template")?;
    tracing::info!("new table range label={} from={} to={}", label, from, to);
    pgtx.batch_execute(&query).await?;
    Ok(Some(to - 1))
}

fn add_timestamp(blocks: &mut [jrpc::Block], logs: &mut Vec<jrpc::Log>) {
    for block in blocks.iter_mut() {
        for tx in block.transactions.iter_mut() {
            tx.block_timestamp = Some(block.timestamp);
        }
    }
    let indexed: HashMap<u64, &jrpc::Block> = blocks.iter().map(|b| (b.number.to(), b)).collect();
    for log in logs {
        if let Some(block) = indexed.get(&log.block_number.to()) {
            log.block_timestamp = Some(block.timestamp);
        }
    }
}

#[tracing::instrument(level="debug" fields(chain) skip_all)]
pub async fn copy_logs(
    pgtx: &Transaction<'_>,
    chain: api::Chain,
    logs: Vec<jrpc::Log>,
) -> Result<u64> {
    const Q: &str = "
        copy logs (
            chain,
            block_num,
            block_timestamp,
            log_idx,
            tx_idx,
            tx_hash,
            address,
            topics,
            data
        )
        from stdin binary
    ";
    let sink = pgtx.copy_in(Q).await.expect("unable to start copy in");
    let writer = BinaryCopyInWriter::new(
        sink,
        &[
            tokio_postgres::types::Type::INT8,
            tokio_postgres::types::Type::INT8,
            tokio_postgres::types::Type::TIMESTAMPTZ,
            tokio_postgres::types::Type::INT4,
            tokio_postgres::types::Type::INT4,
            tokio_postgres::types::Type::BYTEA,
            tokio_postgres::types::Type::BYTEA,
            tokio_postgres::types::Type::BYTEA_ARRAY,
            tokio_postgres::types::Type::BYTEA,
        ],
    );
    pin_mut!(writer);
    for log in logs {
        writer
            .as_mut()
            .write(&[
                &chain,
                &log.block_number,
                &OffsetDateTime::from_unix_timestamp(
                    log.block_timestamp.expect("missing log ts").to::<u64>() as i64,
                )?,
                &log.log_idx,
                &log.tx_idx,
                &log.tx_hash,
                &log.address,
                &log.topics,
                &log.data.to_vec(),
            ])
            .await?;
    }
    writer.finish().await.wrap_err("unable to copy in logs")
}

#[tracing::instrument(level="debug" fields(chain) skip_all)]
pub async fn copy_txs(
    pgtx: &Transaction<'_>,
    chain: api::Chain,
    blocks: &[jrpc::Block],
) -> Result<u64> {
    const Q: &str = r#"
        copy txs (
            chain,
            block_num,
            block_timestamp,
            idx,
            type,
            gas,
            gas_price,
            hash,
            nonce,
            "from",
            "to",
            input,
            value,
            fee_token,
            calls
        )
        from stdin binary
    "#;
    let sink = pgtx.copy_in(Q).await.expect("unable to start copy in");
    let writer = BinaryCopyInWriter::new(
        sink,
        &[
            tokio_postgres::types::Type::INT8,
            tokio_postgres::types::Type::INT8,
            tokio_postgres::types::Type::TIMESTAMPTZ,
            tokio_postgres::types::Type::INT4,
            tokio_postgres::types::Type::INT2,
            tokio_postgres::types::Type::NUMERIC,
            tokio_postgres::types::Type::NUMERIC,
            tokio_postgres::types::Type::BYTEA,
            tokio_postgres::types::Type::BYTEA,
            tokio_postgres::types::Type::BYTEA,
            tokio_postgres::types::Type::BYTEA,
            tokio_postgres::types::Type::BYTEA,
            tokio_postgres::types::Type::NUMERIC,
            tokio_postgres::types::Type::BYTEA,
            tokio_postgres::types::Type::JSONB,
        ],
    );
    pin_mut!(writer);
    for block in blocks {
        for tx in &block.transactions {
            writer
                .as_mut()
                .write(&[
                    &chain,
                    &block.number,
                    &OffsetDateTime::from_unix_timestamp(
                        tx.block_timestamp.expect("missing tx ts").to::<u64>() as i64,
                    )?,
                    &tx.idx,
                    &tx.ty.unwrap_or(U64::from(0)),
                    &tx.gas,
                    &tx.gas_price.unwrap_or(U256::from(0)),
                    &tx.hash,
                    &tx.nonce,
                    &tx.from.to_vec(),
                    &tx.to.unwrap_or_default().to_vec(),
                    &tx.input.to_vec(),
                    &tx.value,
                    &tx.fee_token.as_ref().map(|a| a.to_vec()),
                    &tx.calls
                        .as_ref()
                        .filter(|v| !v.is_empty())
                        .map(|v| tokio_postgres::types::Json(v.as_slice())),
                ])
                .await?;
        }
    }
    writer.finish().await.wrap_err("unable to copy in txs")
}

#[tracing::instrument(level="debug" fields(chain) skip_all)]
pub async fn copy_blocks(
    pgtx: &Transaction<'_>,
    chain: api::Chain,
    blocks: &[jrpc::Block],
) -> Result<u64> {
    const Q: &str = r#"
        copy blocks (
            chain,
            num,
            timestamp,
            size,
            gas_limit,
            gas_used,
            hash,
            nonce,
            receipts_root,
            state_root,
            extra_data,
            miner
        )
        from stdin binary
    "#;
    let sink = pgtx.copy_in(Q).await.expect("unable to start copy in");
    let writer = BinaryCopyInWriter::new(
        sink,
        &[
            tokio_postgres::types::Type::INT8,
            tokio_postgres::types::Type::INT8,
            tokio_postgres::types::Type::TIMESTAMPTZ,
            tokio_postgres::types::Type::INT4,
            tokio_postgres::types::Type::NUMERIC,
            tokio_postgres::types::Type::NUMERIC,
            tokio_postgres::types::Type::BYTEA,
            tokio_postgres::types::Type::BYTEA,
            tokio_postgres::types::Type::BYTEA,
            tokio_postgres::types::Type::BYTEA,
            tokio_postgres::types::Type::BYTEA,
            tokio_postgres::types::Type::BYTEA,
        ],
    );
    pin_mut!(writer);
    for block in blocks {
        writer
            .as_mut()
            .write(&[
                &chain,
                &block.number,
                &OffsetDateTime::from_unix_timestamp(block.timestamp.to())?,
                &block.size,
                &block.gas_limit,
                &block.gas_used,
                &block.hash,
                &block.nonce,
                &block.receipts_root,
                &block.state_root,
                &block.extra_data.to_vec(),
                &block.miner.to_vec(),
            ])
            .await?;
    }
    writer.finish().await.wrap_err("unable to copy in blocks")
}
