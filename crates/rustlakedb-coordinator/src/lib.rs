// Copyright (C) 2026 Sudeshc
// SPDX-License-Identifier: GPL-3.0-or-later

pub mod admin;
pub mod autoloader;
pub mod kafka_ingest;
pub mod maintainer;
pub mod pg_catalog;
pub mod pgoutput;
pub mod security;

use crate::security::{GovernanceState, MaskingRule, SessionContext};
use async_trait::async_trait;
use parking_lot::RwLock;
use rustlakedb_catalog::{
    Catalog, ColumnType, FieldSchema, IcebergTableMetadata, PuffinIndexType, TableCommitProposal,
    ViewDefinition,
};
use rustlakedb_common::{
    assign_split_rendezvous, Result, RustLakeError, TaskAttemptId, WorkerId,
};
use rustlakedb_planner::{CopyFormat, DistributedPlanner, PlannedCommand, PlannerConfig};
use rustlakedb_protocol::{
    ColumnExpr, FilterExpr, IcebergSplit, PartitionMetrics, PhysicalNode, RowBatch, ScalarValue,
    ShuffleBlockLocation, StageDag, TaskCompletionReport, TaskSpec,
};
use rustlakedb_shuffle::ShuffleTransport;
use rustlakedb_storage::IcebergObjectStore;
use rustlakedb_worker::{eval_filter, WorkerNode};
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use uuid::Uuid;

fn now_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Unified Worker RPC client trait (RFC-001):
/// Identical scheduling, retry, and AQE code runs over both `InProcessWorkerClient` (`local[N]`)
/// and `HttpWorkerClient` (multi-node TCP/Kubernetes clusters).
#[async_trait]
pub trait WorkerClient: Send + Sync {
    fn id(&self) -> &WorkerId;
    fn is_healthy(&self) -> bool;
    /// Base HTTP URL if this is a remote `HttpWorkerClient` (used to reuse pooled clients on heartbeat).
    fn base_url(&self) -> Option<&str> {
        None
    }
    /// Clears any tripped circuit-breaker timestamp when a fresh worker heartbeat arrives.
    fn reset_health(&self) {}
    async fn execute_task(&self, task: TaskSpec) -> Result<TaskCompletionReport>;
}

pub struct InProcessWorkerClient {
    pub node: Arc<WorkerNode>,
}

impl InProcessWorkerClient {
    pub fn new(node: Arc<WorkerNode>) -> Self {
        Self { node }
    }
}

#[async_trait]
impl WorkerClient for InProcessWorkerClient {
    fn id(&self) -> &WorkerId {
        &self.node.id
    }

    fn is_healthy(&self) -> bool {
        self.node.is_healthy()
    }

    async fn execute_task(&self, task: TaskSpec) -> Result<TaskCompletionReport> {
        self.node.execute_task(task).await
    }
}

/// Real remote HTTP/TCP worker client for multi-process & multi-node distributed clusters
/// with fast connect timeout (400 ms) and a 3-second circuit breaker for sub-second failover (Wave 1).
pub struct HttpWorkerClient {
    worker_id: WorkerId,
    base_url: String,
    http: reqwest::Client,
    unhealthy_until_ms: AtomicU64,
}

impl HttpWorkerClient {
    pub fn new(worker_id: impl Into<String>, base_url: impl Into<String>) -> Self {
        let worker_id = worker_id.into();
        let base_url = base_url.into();
        // Automatically enable cluster mTLS when RUSTLAKEDB_MTLS_CA/CERT/KEY are configured (Wave 16).
        if let (Ok(ca_p), Ok(cert_p), Ok(key_p)) = (
            std::env::var("RUSTLAKEDB_MTLS_CA"),
            std::env::var("RUSTLAKEDB_MTLS_CERT"),
            std::env::var("RUSTLAKEDB_MTLS_KEY"),
        ) && let (Ok(ca), Ok(cert), Ok(key)) = (
            std::fs::read(&ca_p),
            std::fs::read(&cert_p),
            std::fs::read(&key_p),
        ) && let Ok(client) = Self::new_mtls(&worker_id, &base_url, &ca, &cert, &key)
        {
            return client;
        }
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_millis(400))
            .timeout(Duration::from_secs(120))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            worker_id: WorkerId::new(worker_id),
            base_url: base_url.trim_end_matches('/').to_string(),
            http,
            unhealthy_until_ms: AtomicU64::new(0),
        }
    }

    /// Constructs a mutual-TLS (mTLS) Worker RPC client presenting a cluster-CA-signed client certificate
    /// and strictly validating the remote worker certificate against `ca_pem` (Wave 16).
    pub fn new_mtls(
        worker_id: impl Into<String>,
        base_url: impl Into<String>,
        ca_pem: &[u8],
        client_cert_pem: &[u8],
        client_key_pem: &[u8],
    ) -> Result<Self> {
        let ca_cert = reqwest::Certificate::from_pem(ca_pem)
            .map_err(|e| RustLakeError::Execution(format!("invalid mTLS CA PEM: {e}")))?;
        let mut identity_pem = Vec::with_capacity(client_cert_pem.len() + client_key_pem.len() + 2);
        identity_pem.extend_from_slice(client_cert_pem);
        identity_pem.push(b'\n');
        identity_pem.extend_from_slice(client_key_pem);
        let identity = reqwest::Identity::from_pem(&identity_pem)
            .map_err(|e| RustLakeError::Execution(format!("invalid mTLS client identity PEM: {e}")))?;

        let http = reqwest::Client::builder()
            .use_rustls_tls()
            .tls_built_in_root_certs(false)
            .add_root_certificate(ca_cert)
            .identity(identity)
            .connect_timeout(Duration::from_millis(800))
            .timeout(Duration::from_secs(120))
            .build()
            .map_err(|e| RustLakeError::Execution(format!("build mTLS worker client: {e}")))?;

        Ok(Self {
            worker_id: WorkerId::new(worker_id),
            base_url: base_url.into().trim_end_matches('/').to_string(),
            http,
            unhealthy_until_ms: AtomicU64::new(0),
        })
    }

    fn trip_circuit_breaker(&self) {
        self.unhealthy_until_ms
            .store(now_epoch_ms() + 3_000, Ordering::Relaxed);
    }
}

#[async_trait]
impl WorkerClient for HttpWorkerClient {
    fn id(&self) -> &WorkerId {
        &self.worker_id
    }

    fn is_healthy(&self) -> bool {
        now_epoch_ms() >= self.unhealthy_until_ms.load(Ordering::Relaxed)
    }

    fn base_url(&self) -> Option<&str> {
        Some(&self.base_url)
    }

    fn reset_health(&self) {
        self.unhealthy_until_ms.store(0, Ordering::Relaxed);
    }

    async fn execute_task(&self, task: TaskSpec) -> Result<TaskCompletionReport> {
        if !self.is_healthy() {
            return Err(RustLakeError::WorkerFailed {
                worker_id: self.worker_id.0.clone(),
                reason: "circuit breaker open (worker recently failed)".into(),
            });
        }

        let url = format!("{}/v1/tasks/execute", self.base_url);
        let resp = self
            .http
            .post(&url)
            .json(&task)
            .send()
            .await
            .map_err(|e| {
                self.trip_circuit_breaker();
                RustLakeError::WorkerFailed {
                    worker_id: self.worker_id.0.clone(),
                    reason: format!("network error contacting {url}: {e}"),
                }
            })?;

        if resp.status() == reqwest::StatusCode::SERVICE_UNAVAILABLE {
            self.trip_circuit_breaker();
            return Err(RustLakeError::WorkerFailed {
                worker_id: self.worker_id.0.clone(),
                reason: "remote worker returned 503 Service Unavailable".into(),
            });
        }
        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(RustLakeError::Execution(format!(
                "remote worker {} HTTP {}: {}",
                self.worker_id, status, text
            )));
        }

        self.unhealthy_until_ms.store(0, Ordering::Relaxed);
        resp.json::<TaskCompletionReport>()
            .await
            .map_err(|e| RustLakeError::Execution(format!("decode worker report: {e}")))
    }
}

#[derive(Debug, Clone, Default)]
pub struct QueryExecutionStats {
    pub stages_executed: usize,
    pub tasks_executed: usize,
    pub tasks_retried: usize,
    pub speculative_hedges: usize,
    pub skewed_partitions_detected: Vec<usize>,
    pub aqe_partitions_coalesced: usize,
    pub aqe_skew_splits_applied: usize,
    pub total_shuffled_bytes: usize,
}

#[derive(Debug, Clone)]
pub struct QueryExecutionResult {
    pub command_tag: String,
    pub dag: Option<StageDag>,
    pub batch: RowBatch,
    pub stats: QueryExecutionStats,
}

/// Target-size selective Iceberg `RewriteDataFiles` compaction policy:
/// leaves healthy files untouched, bin-packs small streaming files, splits oversized/skewed files,
/// and rewrites post-delete/merge files once their Deletion Vector bloat exceeds `delete_ratio_threshold`.
#[derive(Debug, Clone)]
pub struct CompactionPolicy {
    pub target_file_bytes: u64,
    pub min_file_bytes: u64,
    pub max_file_bytes: u64,
    pub min_small_files_per_partition: usize,
    pub delete_ratio_threshold: f64,
    pub max_bytes_per_run: u64,
}

impl Default for CompactionPolicy {
    fn default() -> Self {
        Self {
            target_file_bytes: 128 * 1024 * 1024,
            min_file_bytes: 32 * 1024 * 1024,
            max_file_bytes: 256 * 1024 * 1024,
            min_small_files_per_partition: 2,
            delete_ratio_threshold: 0.20,
            max_bytes_per_run: 1024 * 1024 * 1024,
        }
    }
}

impl CompactionPolicy {
    pub fn from_env() -> Self {
        let mut p = Self::default();
        if let Ok(v) = std::env::var("RUSTLAKEDB_COMPACT_TARGET_BYTES")
            && let Ok(b) = v.parse::<u64>()
        {
            p.target_file_bytes = b.max(1024);
        } else if let Ok(v) = std::env::var("RUSTLAKEDB_COMPACT_TARGET_MB")
            && let Ok(mb) = v.parse::<u64>()
        {
            p.target_file_bytes = mb.max(1) * 1024 * 1024;
        }
        if let Ok(v) = std::env::var("RUSTLAKEDB_COMPACT_MIN_BYTES")
            && let Ok(b) = v.parse::<u64>()
        {
            p.min_file_bytes = b;
        } else if let Ok(v) = std::env::var("RUSTLAKEDB_COMPACT_MIN_MB")
            && let Ok(mb) = v.parse::<u64>()
        {
            p.min_file_bytes = mb * 1024 * 1024;
        }
        if let Ok(v) = std::env::var("RUSTLAKEDB_COMPACT_MAX_BYTES")
            && let Ok(b) = v.parse::<u64>()
        {
            p.max_file_bytes = b.max(p.target_file_bytes);
        } else if let Ok(v) = std::env::var("RUSTLAKEDB_COMPACT_MAX_MB")
            && let Ok(mb) = v.parse::<u64>()
        {
            p.max_file_bytes = (mb * 1024 * 1024).max(p.target_file_bytes);
        }
        if let Ok(v) = std::env::var("RUSTLAKEDB_COMPACT_DELETE_RATIO")
            && let Ok(r) = v.parse::<f64>()
        {
            p.delete_ratio_threshold = r.clamp(0.01, 1.0);
        }
        if let Ok(v) = std::env::var("RUSTLAKEDB_COMPACT_MAX_BYTES_PER_RUN")
            && let Ok(b) = v.parse::<u64>()
        {
            p.max_bytes_per_run = b.max(p.target_file_bytes);
        }
        p
    }
}

/// Partition-grouped compaction plan: `(partition_values, selected_files)` plus count of untouched healthy files.
#[derive(Debug, Clone, Default)]
pub struct CompactionSelection {
    pub groups: Vec<(HashMap<String, String>, Vec<rustlakedb_catalog::DataFileEntry>)>,
    pub skipped_healthy_files: usize,
    pub total_candidate_files: usize,
}

/// Selects ONLY small (< `min_file_bytes`), oversized/skewed (> `max_file_bytes`), or heavily-deleted
/// (`deleted_row_count / row_count >= delete_ratio_threshold`) Parquet files per partition, leaving
/// healthy files completely untouched and capping each run to `max_bytes_per_run`.
pub fn select_compaction_candidates(
    snap: &rustlakedb_catalog::IcebergSnapshot,
    policy: &CompactionPolicy,
    force_any_dv: bool,
) -> CompactionSelection {
    let mut by_part: BTreeMap<BTreeMap<String, String>, Vec<&rustlakedb_catalog::DataFileEntry>> =
        BTreeMap::new();
    for df in &snap.data_files {
        let key: BTreeMap<String, String> = df
            .partition_values
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        by_part.entry(key).or_default().push(df);
    }

    let mut sel = CompactionSelection::default();
    let mut budget_used: u64 = 0;

    for (pkey, files) in by_part {
        let mut small = Vec::new();
        let mut skewed_or_bloated = Vec::new();
        let mut healthy = 0usize;

        for df in files {
            let del_ratio = if df.row_count > 0 {
                df.deleted_row_count as f64 / df.row_count as f64
            } else {
                0.0
            };
            let is_oversized = df.byte_size > policy.max_file_bytes;
            let is_bloated_dv = df.dv_path.is_some()
                && (force_any_dv
                    || del_ratio >= policy.delete_ratio_threshold
                    || df.deleted_row_count == 0);
            let is_small = df.byte_size < policy.min_file_bytes;

            if is_oversized || is_bloated_dv {
                skewed_or_bloated.push(df.clone());
            } else if is_small {
                small.push(df.clone());
            } else {
                healthy += 1;
            }
        }

        let mut chosen = skewed_or_bloated;
        if small.len() >= policy.min_small_files_per_partition
            || (!chosen.is_empty() && !small.is_empty())
        {
            chosen.extend(small);
        } else {
            healthy += small.len();
        }

        sel.skipped_healthy_files += healthy;
        if chosen.is_empty() {
            continue;
        }

        // Enforce per-run byte budget while always allowing at least 1 oversized file to split!
        let mut bounded = Vec::new();
        for df in chosen {
            if !bounded.is_empty() && budget_used.saturating_add(df.byte_size) > policy.max_bytes_per_run {
                sel.skipped_healthy_files += 1;
                continue;
            }
            budget_used = budget_used.saturating_add(df.byte_size);
            bounded.push(df);
        }
        if !bounded.is_empty() {
            sel.total_candidate_files += bounded.len();
            let pv: HashMap<String, String> = pkey.into_iter().collect();
            sel.groups.push((pv, bounded));
        }
    }

    sel
}

/// Distributed RustLakeDB Coordinator (RFC-001 + RFC-002 + RFC-004 + Waves 1–10).
pub struct Coordinator {
    pub catalog: Arc<dyn Catalog>,
    pub store: Arc<IcebergObjectStore>,
    pub shuffle: Arc<dyn ShuffleTransport>,
    pub planner: DistributedPlanner,
    pub workers: RwLock<Vec<Arc<dyn WorkerClient>>>,
    /// Last-seen heartbeat timestamp (epoch ms) for dynamically registered workers (Wave 9 TTL eviction).
    pub worker_heartbeats: RwLock<HashMap<String, u64>>,
    /// Speculative straggler execution threshold in ms (0 = disabled, >0 = hedge slow tasks on peer worker, Wave 9).
    pub speculative_threshold_ms: AtomicU64,
    pub max_task_retries: u32,
    pub governance: Arc<GovernanceState>,
    /// Micro-batch staging buffer for record-by-record streaming ingest (`(table, branch) -> ndjson lines`).
    pub ingest_buffers: RwLock<HashMap<(String, String), Vec<String>>>,
    /// Graceful node drain flag (`POST /v1/admin/drain` / `SIGTERM`, Wave 41).
    pub draining: std::sync::atomic::AtomicBool,
}

impl Coordinator {
    pub fn new(
        catalog: Arc<dyn Catalog>,
        store: Arc<IcebergObjectStore>,
        shuffle: Arc<dyn ShuffleTransport>,
        workers: Vec<Arc<WorkerNode>>,
        planner_config: PlannerConfig,
    ) -> Self {
        let clients: Vec<Arc<dyn WorkerClient>> = workers
            .into_iter()
            .map(|w| Arc::new(InProcessWorkerClient::new(w)) as Arc<dyn WorkerClient>)
            .collect();
        Self::with_clients(catalog, store, shuffle, clients, planner_config)
    }

    pub fn with_clients(
        catalog: Arc<dyn Catalog>,
        store: Arc<IcebergObjectStore>,
        shuffle: Arc<dyn ShuffleTransport>,
        workers: Vec<Arc<dyn WorkerClient>>,
        planner_config: PlannerConfig,
    ) -> Self {
        Self {
            catalog,
            store,
            shuffle,
            planner: DistributedPlanner::new(planner_config),
            workers: RwLock::new(workers),
            worker_heartbeats: RwLock::new(HashMap::new()),
            speculative_threshold_ms: AtomicU64::new(0),
            max_task_retries: 3,
            governance: Arc::new(GovernanceState::default()),
            ingest_buffers: RwLock::new(HashMap::new()),
            draining: std::sync::atomic::AtomicBool::new(false),
        }
    }

    pub fn is_draining(&self) -> bool {
        self.draining.load(Ordering::SeqCst)
    }

    pub fn set_draining(&self, draining: bool) {
        self.draining.store(draining, Ordering::SeqCst);
    }

    pub fn ingest_buffer_rows(&self) -> usize {
        self.ingest_buffers
            .read()
            .values()
            .map(Vec::len)
            .sum()
    }

    /// Auto-builds & persists `.hnsw.json` sidecars for newly written or compacted Parquet files
    /// whenever the table has a registered `PuffinIndexType::Hnsw` index (Wave 42).
    async fn auto_build_hnsw_for_files(
        &self,
        meta: &IcebergTableMetadata,
        files: &[rustlakedb_catalog::DataFileEntry],
    ) {
        let Some(hnsw_spec) = meta
            .indexes
            .iter()
            .find(|idx| idx.index_type == PuffinIndexType::Hnsw)
        else {
            return;
        };
        let idx_col = &hnsw_spec.column;
        for df in files {
            if let Ok(fb) = self
                .store
                .read_data_file_with_dv(&df.file_path, df.dv_path.as_deref(), &meta.schema, None)
                .await
            {
                let mut hnsw = rustlakedb_storage::hnsw::HnswIndex::new(8, 32);
                for (row_idx, row) in fb.rows.iter().enumerate() {
                    let vec_opt = match row.get(idx_col) {
                        Some(ScalarValue::Json(serde_json::Value::Array(arr))) => {
                            Some(arr.iter().filter_map(|v| v.as_f64()).collect::<Vec<_>>())
                        }
                        Some(ScalarValue::Utf8(s)) => {
                            let t = s.trim().trim_start_matches('[').trim_end_matches(']');
                            let v: Vec<f64> = t
                                .split(',')
                                .filter_map(|p| p.trim().parse::<f64>().ok())
                                .collect();
                            if v.is_empty() { None } else { Some(v) }
                        }
                        _ => None,
                    };
                    if let Some(v) = vec_opt
                        && !v.is_empty()
                    {
                        hnsw.insert(row_idx as u32, v);
                    }
                }
                let _ = self.store.write_hnsw_index(&df.file_path, &hnsw).await;
            }
        }
    }

    /// Reads all active (non-deleted) rows of a table on `branch` (used by `ASOF JOIN`, Wave 42).
    async fn read_full_table_rows(
        &self,
        meta: &IcebergTableMetadata,
        branch: &str,
    ) -> Result<Vec<BTreeMap<String, ScalarValue>>> {
        let snap = meta.current_snapshot(branch)?;
        let mut out = Vec::new();
        for df in &snap.data_files {
            let fb = self
                .store
                .read_data_file_with_aliases_and_dv(
                    &df.file_path,
                    df.dv_path.as_deref(),
                    &meta.schema,
                    &meta.column_aliases,
                    None,
                    None,
                )
                .await?;
            out.extend(fb.rows);
        }
        Ok(out)
    }

    /// Graceful Day-2 Ops Node Drain (Wave 41):
    /// 1. Marks node as draining (`/readyz` -> 503, rejects new SQL/ingest requests)
    /// 2. Flushes all pending streaming micro-batch buffers so zero rows are lost
    /// 3. Waits up to `timeout` for in-flight queries to finish cleanly
    /// 4. Steps down Raft leadership so a peer takes over immediately
    pub async fn drain_gracefully(&self, timeout: std::time::Duration) -> serde_json::Value {
        let t0 = std::time::Instant::now();
        self.draining.store(true, Ordering::SeqCst);
        let flushed_rows = self.flush_all_ingest_buffers().await;
        while !self.governance.active_queries_snapshot().is_empty() && t0.elapsed() < timeout {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        let remaining_active = self.governance.active_queries_snapshot().len();
        let raft_stepped_down = self.catalog.step_down_leader();
        serde_json::json!({
            "status": "drained",
            "draining": true,
            "flushed_ingest_rows": flushed_rows,
            "remaining_active_queries": remaining_active,
            "raft_stepped_down": raft_stepped_down,
            "elapsed_ms": t0.elapsed().as_millis() as u64,
        })
    }

    /// On-Demand Consistent Catalog DR Backup with Read-Back SHA-256 Checksum Verification (Wave 41):
    /// Serializes the full Raft catalog state (tables, views, governance) to object storage and
    /// immediately reads it back to verify byte-for-byte SHA-256 integrity.
    pub async fn backup_catalog_snapshot(
        &self,
        session: &SessionContext,
        prefix: Option<&str>,
    ) -> Result<serde_json::Value> {
        let snap = self.catalog.export_catalog_snapshot().ok_or_else(|| {
            RustLakeError::Catalog("catalog backend does not support snapshot export".into())
        })?;
        let tables_count = snap.tables.len();
        let views_count = snap.views.len();
        let bytes = serde_json::to_vec(&snap)?;
        let digest = ring::digest::digest(&ring::digest::SHA256, &bytes);
        let sha256_hex: String = digest
            .as_ref()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        let ts = security::epoch_ms();
        let clean_prefix = prefix
            .unwrap_or("_backups/catalog")
            .trim_matches('/');
        let backup_key = format!("{clean_prefix}/catalog-backup-{ts}-{}.json", Uuid::new_v4());
        self.store.put_raw_bytes(&backup_key, bytes.clone()).await?;
        // Read-back DR integrity verification
        let verify_bytes = self.store.get_raw_bytes(&backup_key).await?;
        let verify_digest = ring::digest::digest(&ring::digest::SHA256, &verify_bytes);
        let verify_hex: String = verify_digest
            .as_ref()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        if verify_hex != sha256_hex {
            return Err(RustLakeError::Execution(format!(
                "catalog backup checksum mismatch: expected {sha256_hex}, got {verify_hex}"
            )));
        }
        // Also verify deserialization round-trip cleanly
        let _: rustlakedb_catalog::FullCatalogSnapshot = serde_json::from_slice(&verify_bytes)?;
        self.governance
            .record_audit(&session.user, "BACKUP CATALOG", &backup_key, "OK");
        let _ = self
            .catalog
            .apply_governance(rustlakedb_catalog::GovernanceOp::RecordAudit(
                security::make_persisted_audit(session, "BACKUP CATALOG", &backup_key, "OK", "ADMIN"),
            ))
            .await;
        Ok(serde_json::json!({
            "status": "verified",
            "backup_path": backup_key,
            "storage_uri": self.store.base_uri().unwrap_or("memory://"),
            "sha256": sha256_hex,
            "checksum_verified": true,
            "byte_size": bytes.len(),
            "tables": tables_count,
            "views": views_count,
            "timestamp_ms": ts,
        }))
    }

    /// Buffers record-by-record streaming NDJSON lines in RAM and auto-flushes into a single clean
    /// Parquet file once `flush_rows` (default `1,000`) is reached or `force_flush` is set.
    /// Eliminates small-file amplification from high-frequency single-record streaming producers!
    pub async fn ingest_ndjson_buffered(
        &self,
        table_name: &str,
        branch: &str,
        ndjson: &str,
        on_error_continue: bool,
        force_flush: bool,
    ) -> Result<(usize, usize, bool)> {
        let flush_rows: usize = std::env::var("RUSTLAKEDB_INGEST_FLUSH_ROWS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(1_000)
            .max(1);
        let key = (table_name.to_string(), branch.to_string());
        let incoming: Vec<String> = ndjson
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .map(String::from)
            .collect();
        let buffered_count = incoming.len();
        let to_flush: Option<Vec<String>> = {
            let mut map = self.ingest_buffers.write();
            let buf = map.entry(key.clone()).or_default();
            buf.extend(incoming);
            if force_flush || buf.len() >= flush_rows {
                Some(std::mem::take(buf))
            } else {
                None
            }
        };
        if let Some(lines) = to_flush {
            if lines.is_empty() {
                return Ok((0, 0, true));
            }
            let payload = lines.join("\n");
            let (loaded, dlq) = self
                .ingest_ndjson(table_name, branch, &payload, on_error_continue)
                .await?;
            Ok((loaded, dlq, true))
        } else {
            Ok((buffered_count, 0, false))
        }
    }

    /// Flushes all pending buffered streaming micro-batches into clean Parquet files (called by
    /// the background 1-second timer and on graceful shutdown).
    pub async fn flush_all_ingest_buffers(&self) -> usize {
        let pending: Vec<((String, String), Vec<String>)> = {
            let mut map = self.ingest_buffers.write();
            map.drain().filter(|(_, v)| !v.is_empty()).collect()
        };
        let mut flushed_rows = 0usize;
        for ((table, branch), lines) in pending {
            let payload = lines.join("\n");
            match self.ingest_ndjson(&table, &branch, &payload, true).await {
                Ok((loaded, _)) => flushed_rows += loaded,
                Err(e) => {
                    tracing::warn!(table = %table, error = %e, "buffered ingest flush failed");
                }
            }
        }
        flushed_rows
    }

    /// Dynamically registers or refreshes a remote HTTP worker node at runtime (Wave 7 + Wave 9 TTL).
    /// Reuses the existing pooled `HttpWorkerClient` when `(worker_id, url)` is unchanged so periodic
    /// 2-second heartbeats allocate ZERO new `reqwest::Client` / `rustls` RootCertStores!
    pub fn register_worker(&self, worker_id: &str, url: &str) -> usize {
        let clean_url = url.trim_end_matches('/');
        let mut guard = self.workers.write();
        if let Some(pos) = guard.iter().position(|w| w.id().0 == worker_id) {
            if guard[pos].base_url() == Some(clean_url) {
                guard[pos].reset_health();
            } else {
                guard[pos] = Arc::new(HttpWorkerClient::new(worker_id, clean_url));
            }
        } else {
            guard.push(Arc::new(HttpWorkerClient::new(worker_id, clean_url)));
        }
        self.worker_heartbeats
            .write()
            .insert(worker_id.to_string(), now_epoch_ms());
        guard.len()
    }

    /// Evicts dynamically registered workers whose last heartbeat is older than `ttl_ms` (Wave 9).
    pub fn evict_stale_workers(&self, ttl_ms: u64) -> usize {
        self.evict_stale_workers_at(now_epoch_ms(), ttl_ms)
    }

    /// Deterministic TTL eviction helper (evicts workers with `now_ms - last_seen > ttl_ms`).
    pub fn evict_stale_workers_at(&self, now_ms: u64, ttl_ms: u64) -> usize {
        let mut hb = self.worker_heartbeats.write();
        let stale: Vec<String> = hb
            .iter()
            .filter(|(_, last)| now_ms.saturating_sub(**last) > ttl_ms)
            .map(|(id, _)| id.clone())
            .collect();
        if stale.is_empty() {
            return 0;
        }
        for id in &stale {
            hb.remove(id);
        }
        let mut guard = self.workers.write();
        let before = guard.len();
        guard.retain(|w| !stale.contains(&w.id().0));
        before.saturating_sub(guard.len())
    }

    pub fn workers_snapshot(&self) -> Vec<Arc<dyn WorkerClient>> {
        self.workers.read().clone()
    }

    pub async fn execute_sql(&self, sql: &str, branch: &str) -> Result<QueryExecutionResult> {
        self.execute_sql_with_session(sql, branch, &SessionContext::default())
            .await
    }

    pub async fn execute_sql_with_session(
        &self,
        sql: &str,
        branch: &str,
        session: &SessionContext,
    ) -> Result<QueryExecutionResult> {
        self.execute_sql_traced(sql, branch, session, None).await
    }

    pub async fn execute_sql_traced(
        &self,
        sql: &str,
        branch: &str,
        session: &SessionContext,
        trace_id: Option<&str>,
    ) -> Result<QueryExecutionResult> {
        if self.is_draining() {
            return Err(RustLakeError::Execution(
                "coordinator node is draining; retry request on a healthy peer".into(),
            ));
        }
        let trimmed = sql.trim().trim_end_matches(';').trim();
        let lower = trimmed.to_lowercase();

        // Wave 29: Hydrate latest Raft-replicated RBAC/RLS/Masking state on non-superuser sessions
        // so restarted or follower HA Coordinators enforce identical governance immediately!
        if !session.is_superuser()
            && let Ok(gov) = self.catalog.get_governance().await
        {
            self.governance.hydrate_from_catalog(gov);
        }

        // Active query cancellation (`CANCEL QUERY '<query_id>'`, Wave 21)
        if lower.starts_with("cancel query ") {
            let target_id = trimmed["cancel query ".len()..]
                .trim()
                .trim_matches('\'')
                .trim_matches('"');
            let was_active = self.governance.cancel_query(target_id);
            return Ok(QueryExecutionResult {
                command_tag: format!("CANCEL {}", if was_active { 1 } else { 0 }),
                dag: None,
                batch: RowBatch::new(
                    vec!["query_id".into(), "cancelled".into()],
                    vec![BTreeMap::from([
                        ("query_id".into(), ScalarValue::Utf8(target_id.to_string())),
                        ("cancelled".into(), ScalarValue::Bool(true)),
                    ])],
                ),
                stats: QueryExecutionStats::default(),
            });
        }

        if lower == "show external catalogs" {
            if let Ok(gov) = self.catalog.get_governance().await {
                self.governance.hydrate_from_catalog(gov);
            }
            let cats = self.governance.list_external_catalogs();
            let rows: Vec<BTreeMap<String, ScalarValue>> = cats
                .into_iter()
                .map(|c| {
                    BTreeMap::from([
                        ("catalog_name".into(), ScalarValue::Utf8(c.name)),
                        ("catalog_type".into(), ScalarValue::Utf8(c.catalog_type)),
                        ("uri".into(), ScalarValue::Utf8(c.uri)),
                        ("auth_configured".into(), ScalarValue::Bool(c.token.is_some())),
                    ])
                })
                .collect();
            let n = rows.len();
            return Ok(QueryExecutionResult {
                command_tag: format!("SELECT {n}"),
                dag: None,
                batch: RowBatch::new(
                    vec![
                        "catalog_name".into(),
                        "catalog_type".into(),
                        "uri".into(),
                        "auth_configured".into(),
                    ],
                    rows,
                ),
                stats: QueryExecutionStats::default(),
            });
        }

        // Wave 42: `system.models` & `system.feature_views` ML Registry virtual tables
        if lower.contains("system.models") && lower.starts_with("select ") {
            return Box::pin(self.execute_sql_traced("SHOW MODELS", branch, session, trace_id)).await;
        }
        if lower.contains("system.feature_views") && lower.starts_with("select ") {
            return Box::pin(self.execute_sql_traced("SHOW FEATURE VIEWS", branch, session, trace_id))
                .await;
        }
        if lower.contains("system.users") && lower.starts_with("select ") {
            return Box::pin(self.execute_sql_traced("SHOW USERS", branch, session, trace_id)).await;
        }

        // Wave 37: `SHOW VIEWS` catalog inspection
        if lower == "show views" {
            let views = self.catalog.list_views().await?;
            let rows: Vec<BTreeMap<String, ScalarValue>> = views
                .into_iter()
                .map(|v| {
                    BTreeMap::from([
                        ("view_name".into(), ScalarValue::Utf8(v.name)),
                        ("materialized".into(), ScalarValue::Bool(v.materialized)),
                        ("query_sql".into(), ScalarValue::Utf8(v.query_sql)),
                    ])
                })
                .collect();
            let n = rows.len();
            return Ok(QueryExecutionResult {
                command_tag: format!("SELECT {n}"),
                dag: None,
                batch: RowBatch::new(
                    vec!["view_name".into(), "materialized".into(), "query_sql".into()],
                    rows,
                ),
                stats: QueryExecutionStats::default(),
            });
        }

        // Wave 37: `WITH RECURSIVE <cte> [(cols)] AS (<anchor> UNION [ALL] <recursive>) <outer>`
        if lower.starts_with("with recursive ")
            && let Some(rec_res) =
                Box::pin(self.try_execute_recursive_cte(trimmed, branch, session)).await?
        {
            return Ok(rec_res);
        }

        // Wave 32: `UNNEST(ARRAY[...])` & `JSONB_ARRAY_ELEMENTS(...)` table-valued array unnesting!
        if (lower.contains("unnest(") || lower.contains("jsonb_array_elements("))
            && let Some(unnest_res) =
                Box::pin(self.try_execute_unnest(trimmed, branch, session)).await?
        {
            return Ok(unnest_res);
        }

        // Virtual governance & observability system tables (Wave 3)
        if lower.contains("system.query_history") {
            let entries = self.governance.query_history_snapshot();
            let cols = vec![
                "query_id".into(),
                "user_name".into(),
                "sql".into(),
                "status".into(),
                "rows_returned".into(),
                "elapsed_ms".into(),
                "timestamp_ms".into(),
            ];
            let rows: Vec<BTreeMap<String, ScalarValue>> = entries
                .into_iter()
                .map(|e| {
                    BTreeMap::from([
                        ("query_id".into(), ScalarValue::Utf8(e.query_id)),
                        ("user_name".into(), ScalarValue::Utf8(e.user)),
                        ("sql".into(), ScalarValue::Utf8(e.sql)),
                        ("status".into(), ScalarValue::Utf8(e.status)),
                        ("rows_returned".into(), ScalarValue::Int64(e.rows_returned as i64)),
                        ("elapsed_ms".into(), ScalarValue::Int64(e.elapsed_ms as i64)),
                        ("timestamp_ms".into(), ScalarValue::Int64(e.timestamp_ms as i64)),
                    ])
                })
                .collect();
            let n = rows.len();
            return Ok(QueryExecutionResult {
                command_tag: format!("SELECT {n}"),
                dag: None,
                batch: RowBatch::new(cols, rows),
                stats: QueryExecutionStats::default(),
            });
        }
        if lower.contains("system.audit_log") {
            if let Ok(gov) = self.catalog.get_governance().await {
                self.governance.hydrate_from_catalog(gov);
            }
            let entries = self.governance.audit_log_snapshot();
            let cols = vec![
                "timestamp_ms".into(),
                "user_name".into(),
                "action".into(),
                "target".into(),
                "outcome".into(),
            ];
            let rows: Vec<BTreeMap<String, ScalarValue>> = entries
                .into_iter()
                .map(|e| {
                    BTreeMap::from([
                        ("timestamp_ms".into(), ScalarValue::Int64(e.timestamp_ms as i64)),
                        ("user_name".into(), ScalarValue::Utf8(e.user)),
                        ("action".into(), ScalarValue::Utf8(e.action)),
                        ("target".into(), ScalarValue::Utf8(e.target)),
                        ("outcome".into(), ScalarValue::Utf8(e.outcome)),
                    ])
                })
                .collect();
            let n = rows.len();
            return Ok(QueryExecutionResult {
                command_tag: format!("SELECT {n}"),
                dag: None,
                batch: RowBatch::new(cols, rows),
                stats: QueryExecutionStats::default(),
            });
        }
        if lower.contains("system.access_history") {
            if let Ok(gov) = self.catalog.get_governance().await {
                self.governance.hydrate_from_catalog(gov);
            }
            let entries = self.governance.access_history_snapshot();
            let cols = vec![
                "timestamp_ms".into(),
                "query_id".into(),
                "user_name".into(),
                "role_name".into(),
                "table_name".into(),
                "columns".into(),
                "action".into(),
                "protocol".into(),
            ];
            let rows: Vec<BTreeMap<String, ScalarValue>> = entries
                .into_iter()
                .map(|e| {
                    BTreeMap::from([
                        ("timestamp_ms".into(), ScalarValue::Int64(e.timestamp_ms as i64)),
                        ("query_id".into(), ScalarValue::Utf8(e.query_id)),
                        ("user_name".into(), ScalarValue::Utf8(e.user)),
                        ("role_name".into(), ScalarValue::Utf8(e.role)),
                        ("table_name".into(), ScalarValue::Utf8(e.table)),
                        ("columns".into(), ScalarValue::Utf8(e.columns.join(","))),
                        ("action".into(), ScalarValue::Utf8(e.action)),
                        ("protocol".into(), ScalarValue::Utf8(e.protocol)),
                    ])
                })
                .collect();
            let n = rows.len();
            return Ok(QueryExecutionResult {
                command_tag: format!("SELECT {n}"),
                dag: None,
                batch: RowBatch::new(cols, rows),
                stats: QueryExecutionStats::default(),
            });
        }
        if lower.contains("system.lineage") {
            if let Ok(gov) = self.catalog.get_governance().await {
                self.governance.hydrate_from_catalog(gov);
            }
            let entries = self.governance.lineage_snapshot();
            let cols = vec![
                "source_table".into(),
                "target_table".into(),
                "operation".into(),
                "user_name".into(),
                "timestamp_ms".into(),
            ];
            let rows: Vec<BTreeMap<String, ScalarValue>> = entries
                .into_iter()
                .map(|e| {
                    BTreeMap::from([
                        ("source_table".into(), ScalarValue::Utf8(e.source_table)),
                        ("target_table".into(), ScalarValue::Utf8(e.target_table)),
                        ("operation".into(), ScalarValue::Utf8(e.operation)),
                        ("user_name".into(), ScalarValue::Utf8(e.user)),
                        ("timestamp_ms".into(), ScalarValue::Int64(e.timestamp_ms as i64)),
                    ])
                })
                .collect();
            let n = rows.len();
            return Ok(QueryExecutionResult {
                command_tag: format!("SELECT {n}"),
                dag: None,
                batch: RowBatch::new(cols, rows),
                stats: QueryExecutionStats::default(),
            });
        }
        if lower.contains("system.tags") {
            let tables = self.catalog.list_tables().await?;
            let cols = vec!["table_name".into(), "tag_key".into(), "tag_value".into()];
            let mut rows = Vec::new();
            for t in tables {
                if let Ok(meta) = self.catalog.get_table(&t).await {
                    for (k, v) in meta.tags {
                        rows.push(BTreeMap::from([
                            ("table_name".into(), ScalarValue::Utf8(meta.table_name.clone())),
                            ("tag_key".into(), ScalarValue::Utf8(k)),
                            ("tag_value".into(), ScalarValue::Utf8(v)),
                        ]));
                    }
                }
            }
            let n = rows.len();
            return Ok(QueryExecutionResult {
                command_tag: format!("SELECT {n}"),
                dag: None,
                batch: RowBatch::new(cols, rows),
                stats: QueryExecutionStats::default(),
            });
        }
        if lower.contains("system.snapshots") {
            let tables = self.catalog.list_tables().await?;
            let cols = vec![
                "table_name".into(),
                "snapshot_id".into(),
                "parent_snapshot_id".into(),
                "timestamp_ms".into(),
                "file_count".into(),
                "row_count".into(),
            ];
            let mut rows = Vec::new();
            for t in tables {
                if let Ok(meta) = self.catalog.get_table(&t).await {
                    for snap in meta.snapshots.values() {
                        let rc: u64 = snap.data_files.iter().map(|f| f.row_count).sum();
                        rows.push(BTreeMap::from([
                            ("table_name".into(), ScalarValue::Utf8(meta.table_name.clone())),
                            ("snapshot_id".into(), ScalarValue::Int64(snap.snapshot_id as i64)),
                            (
                                "parent_snapshot_id".into(),
                                snap.parent_snapshot_id
                                    .map(|p| ScalarValue::Int64(p as i64))
                                    .unwrap_or(ScalarValue::Null),
                            ),
                            ("timestamp_ms".into(), ScalarValue::Int64(snap.timestamp_ms as i64)),
                            ("file_count".into(), ScalarValue::Int64(snap.data_files.len() as i64)),
                            ("row_count".into(), ScalarValue::Int64(rc as i64)),
                        ]));
                    }
                }
            }
            let n = rows.len();
            return Ok(QueryExecutionResult {
                command_tag: format!("SELECT {n}"),
                dag: None,
                batch: RowBatch::new(cols, rows),
                stats: QueryExecutionStats::default(),
            });
        }
        if lower.contains("system.tables") {
            let tables = self.catalog.list_tables().await?;
            let cols = vec![
                "table_name".into(),
                "format_version".into(),
                "columns".into(),
                "snapshots".into(),
                "total_rows".into(),
                "total_bytes".into(),
                "tags".into(),
            ];
            let mut rows = Vec::new();
            for t in tables {
                if let Ok(meta) = self.catalog.get_table(&t).await {
                    let tags_str = serde_json::to_string(&meta.tags).unwrap_or_default();
                    rows.push(BTreeMap::from([
                        ("table_name".into(), ScalarValue::Utf8(meta.table_name.clone())),
                        ("format_version".into(), ScalarValue::Int64(meta.format_version as i64)),
                        ("columns".into(), ScalarValue::Int64(meta.schema.len() as i64)),
                        ("snapshots".into(), ScalarValue::Int64(meta.snapshots.len() as i64)),
                        ("total_rows".into(), ScalarValue::Int64(meta.total_rows(branch) as i64)),
                        ("total_bytes".into(), ScalarValue::Int64(meta.total_bytes(branch) as i64)),
                        ("tags".into(), ScalarValue::Utf8(tags_str)),
                    ]));
                }
            }
            let n = rows.len();
            return Ok(QueryExecutionResult {
                command_tag: format!("SELECT {n}"),
                dag: None,
                batch: RowBatch::new(cols, rows),
                stats: QueryExecutionStats::default(),
            });
        }

        let qid = Uuid::new_v4().to_string();
        let tid = trace_id
            .map(String::from)
            .unwrap_or_else(|| Uuid::new_v4().simple().to_string());
        let span_id = Uuid::new_v4().simple().to_string()[..16].to_string();
        let start_ms = security::epoch_ms();
        self.governance
            .register_active_query(&qid, &session.user, trimmed)?;
        let t0 = std::time::Instant::now();
        let res = Box::pin(self.execute_sql_inner(trimmed, branch, session)).await;
        self.governance.finish_active_query(&qid);
        let elapsed_ms = t0.elapsed().as_millis() as u64;

        let mut attrs = BTreeMap::from([
            ("db.system".into(), "rustlakedb".into()),
            ("db.user".into(), session.user.clone()),
            ("db.statement".into(), trimmed.chars().take(160).collect()),
        ]);
        if let Ok(ref ok) = res {
            attrs.insert("db.rows_returned".into(), ok.batch.num_rows().to_string());
            attrs.insert("db.stages".into(), ok.stats.stages_executed.to_string());
            attrs.insert("db.tasks".into(), ok.stats.tasks_executed.to_string());
        }
        self.governance.record_span(security::TraceSpan {
            trace_id: tid,
            span_id,
            parent_span_id: None,
            name: "coordinator.execute_sql".into(),
            service: "rustlakedb-coordinator".into(),
            start_ms,
            duration_ms: elapsed_ms,
            attributes: attrs,
        });

        match &res {
            Ok(ok) => {
                self.governance.record_query(
                    qid,
                    &session.user,
                    trimmed,
                    "OK",
                    ok.batch.num_rows(),
                    elapsed_ms,
                );
            }
            Err(e) => {
                self.governance.record_query(
                    qid,
                    &session.user,
                    trimmed,
                    &format!("ERROR: {e}"),
                    0,
                    elapsed_ms,
                );
            }
        }
        res
    }

    async fn execute_sql_inner(
        &self,
        sql: &str,
        branch: &str,
        session: &SessionContext,
    ) -> Result<QueryExecutionResult> {
        if let Some(compat) = pg_catalog::try_handle_pg_compat(self, sql).await {
            return compat;
        }

        // Transparently expand SQL UDFs, virtual views as CTEs, and scalar/IN/NOT IN/EXISTS/NOT EXISTS subqueries.
        let with_udfs = self.governance.expand_udfs(sql);
        let with_views = self.expand_virtual_views(&with_udfs).await;
        let effective_sql = self
            .rewrite_subqueries(&with_views, branch, session)
            .await?;

        let cmd = self
            .planner
            .plan_command(&effective_sql, branch, self.catalog.as_ref())
            .await?;

        match cmd {
            PlannedCommand::Query(mut dag) => {
                let tables = collect_dag_tables(&dag);
                let qid_str = dag.query_id.to_string();
                let mut table_tags: HashMap<String, BTreeMap<String, String>> = HashMap::new();
                for t in &tables {
                    self.governance.check_access(session, t, "SELECT")?;
                    if let Ok(meta) = self.catalog.get_table(t).await
                        && !meta.tags.is_empty()
                    {
                        table_tags.insert(t.clone(), meta.tags);
                    }
                }
                inject_rls_into_dag(&mut dag, session, &self.governance);
                track_hot_json_paths_in_dag(&dag, &self.governance);
                let mut res = self.execute_dag(dag).await?;
                self.governance.enforce_column_grants(
                    session,
                    &tables,
                    &res.batch,
                    &effective_sql,
                )?;
                self.governance
                    .apply_masking(session, &tables, &mut res.batch);
                self.governance
                    .apply_tag_masking(session, &table_tags, &mut res.batch);
                for t in &tables {
                    let entry = self.governance.record_access(
                        &qid_str,
                        session,
                        t,
                        res.batch.columns.clone(),
                        "SELECT",
                        "SQL",
                    );
                    let _ = self
                        .catalog
                        .apply_governance(rustlakedb_catalog::GovernanceOp::RecordAccess(entry))
                        .await;
                }
                Ok(res)
            }
            PlannedCommand::ExplainAnalyze(mut dag) => {
                let tables = collect_dag_tables(&dag);
                for t in &tables {
                    self.governance.check_access(session, t, "SELECT")?;
                }
                inject_rls_into_dag(&mut dag, session, &self.governance);
                let t0 = std::time::Instant::now();
                let res = self.execute_dag(dag.clone()).await?;
                let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
                let mut rows = Vec::new();
                for note in &dag.cbo_notes {
                    rows.push(BTreeMap::from([(
                        "QUERY PLAN".to_string(),
                        ScalarValue::Utf8(note.clone()),
                    )]));
                }
                for stage in &dag.stages {
                    let line = format!(
                        "Stage {} | deps={:?} | partitions={} | shuffle={:?}",
                        stage.stage_id, stage.upstream_stages, stage.num_partitions, stage.shuffle_mode
                    );
                    rows.push(BTreeMap::from([(
                        "QUERY PLAN".to_string(),
                        ScalarValue::Utf8(line),
                    )]));
                }
                let summary = format!(
                    "Execution Summary: elapsed={:.2} ms | rows={} | stages={} | tasks={} | retries={} | aqe_coalesced={} | aqe_skew_splits={} | shuffled_bytes={} | cache_hits={} | partition_pruned={} | puffin_pruned={} | zonemap_pruned={}",
                    elapsed_ms,
                    res.batch.num_rows(),
                    res.stats.stages_executed,
                    res.stats.tasks_executed,
                    res.stats.tasks_retried,
                    res.stats.aqe_partitions_coalesced,
                    res.stats.aqe_skew_splits_applied,
                    res.stats.total_shuffled_bytes,
                    self.store.cache_hits.load(Ordering::Relaxed),
                    self.store.files_pruned_by_partition.load(Ordering::Relaxed),
                    self.store.files_pruned_by_puffin.load(Ordering::Relaxed),
                    self.store.files_pruned_by_zonemap.load(Ordering::Relaxed),
                );
                rows.push(BTreeMap::from([(
                    "QUERY PLAN".to_string(),
                    ScalarValue::Utf8(summary),
                )]));
                Ok(QueryExecutionResult {
                    command_tag: format!("EXPLAIN ANALYZE {}", rows.len()),
                    dag: Some(dag),
                    batch: RowBatch::new(vec!["QUERY PLAN".into()], rows),
                    stats: res.stats,
                })
            }
            PlannedCommand::Explain(dag) => {
                let mut rows = Vec::new();
                for note in &dag.cbo_notes {
                    rows.push(BTreeMap::from([(
                        "QUERY PLAN".to_string(),
                        ScalarValue::Utf8(note.clone()),
                    )]));
                }
                for stage in &dag.stages {
                    let line = format!(
                        "Stage {} | deps={:?} | partitions={} | shuffle={:?} | output_part={:?}",
                        stage.stage_id,
                        stage.upstream_stages,
                        stage.num_partitions,
                        stage.shuffle_mode,
                        stage.output_partitioning
                    );
                    rows.push(BTreeMap::from([(
                        "QUERY PLAN".to_string(),
                        ScalarValue::Utf8(line),
                    )]));
                }
                Ok(QueryExecutionResult {
                    command_tag: format!("EXPLAIN {}", rows.len()),
                    dag: Some(dag),
                    batch: RowBatch::new(vec!["QUERY PLAN".into()], rows),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::ExplainJson(dag) => {
                let stages_json: Vec<serde_json::Value> = dag
                    .stages
                    .iter()
                    .map(|s| {
                        serde_json::json!({
                            "stage_id": s.stage_id,
                            "upstream_stages": s.upstream_stages,
                            "num_partitions": s.num_partitions,
                            "shuffle_mode": format!("{:?}", s.shuffle_mode),
                            "output_partitioning": format!("{:?}", s.output_partitioning),
                        })
                    })
                    .collect();
                let doc = serde_json::json!([{
                    "Plan": {
                        "Engine": "RustLakeDB",
                        "QueryId": dag.query_id.0.to_string(),
                        "CboNotes": dag.cbo_notes,
                        "StageCount": dag.stages.len(),
                        "Stages": stages_json,
                    }
                }]);
                let rows = vec![BTreeMap::from([(
                    "QUERY PLAN".to_string(),
                    ScalarValue::Utf8(serde_json::to_string_pretty(&doc).unwrap_or_default()),
                )])];
                Ok(QueryExecutionResult {
                    command_tag: "EXPLAIN 1".into(),
                    dag: Some(dag),
                    batch: RowBatch::new(vec!["QUERY PLAN".into()], rows),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::CreateTable {
                table_name,
                schema,
                if_not_exists,
                partition_by,
                column_defaults,
                check_constraints,
            } => {
                if if_not_exists && self.catalog.get_table(&table_name).await.is_ok() {
                    return Ok(QueryExecutionResult {
                        command_tag: "CREATE TABLE".into(),
                        dag: None,
                        batch: RowBatch::default(),
                        stats: QueryExecutionStats::default(),
                    });
                }
                let mut meta = IcebergTableMetadata::new(&table_name, schema);
                meta.partition_by = partition_by;
                meta.column_defaults = column_defaults;
                meta.check_constraints = check_constraints;
                self.catalog.create_table(meta.clone()).await?;
                self.store.write_iceberg_metadata(&meta, "main").await?;
                self.governance
                    .record_audit(&session.user, "CREATE TABLE", &table_name, "OK");
                Ok(QueryExecutionResult {
                    command_tag: "CREATE TABLE".into(),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::CreateTableAs {
                table_name,
                query_sql,
            } => {
                let rows_written = self
                    .materialize_view_table(&table_name, &query_sql, branch, session)
                    .await?;
                if let Some(src) = extract_primary_from_table(&query_sql) {
                    self.governance
                        .record_lineage(&src, &table_name, "CREATE TABLE AS", &session.user);
                    let _ = self
                        .catalog
                        .apply_governance(rustlakedb_catalog::GovernanceOp::RecordLineage(
                            rustlakedb_catalog::PersistedLineageEdge {
                                source_table: src,
                                target_table: table_name.clone(),
                                operation: "CREATE TABLE AS".into(),
                                user: session.user.clone(),
                                timestamp_ms: crate::security::epoch_ms(),
                            },
                        ))
                        .await;
                }
                Ok(QueryExecutionResult {
                    command_tag: format!("SELECT {rows_written}"),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::InsertSelect {
                table_name,
                query_sql,
            } => {
                self.governance.check_access(session, &table_name, "INSERT")?;
                let res = Box::pin(self.execute_sql_inner(&query_sql, branch, session)).await?;
                let meta = self.catalog.get_table(&table_name).await?;
                let snap = meta.current_snapshot(branch)?;
                let count = res.batch.num_rows();
                if count > 0 {
                    // Map positional result columns onto target table schema names when needed.
                    let target_cols: Vec<String> =
                        meta.schema.iter().map(|f| f.name.clone()).collect();
                    let mapped_rows: Vec<BTreeMap<String, ScalarValue>> = res
                        .batch
                        .rows
                        .into_iter()
                        .map(|r| {
                            let mut out = BTreeMap::new();
                            for (idx, tc) in target_cols.iter().enumerate() {
                                let v = r
                                    .get(tc)
                                    .or_else(|| res.batch.columns.get(idx).and_then(|sc| r.get(sc)))
                                    .cloned()
                                    .unwrap_or(ScalarValue::Null);
                                out.insert(tc.clone(), v);
                            }
                            out
                        })
                        .collect();
                    let mut batch = RowBatch::new(target_cols, mapped_rows);
                    enforce_table_schema(&meta, &mut batch)?;
                    let added_files = self
                        .write_partitioned_data_files(&meta, "ins-sel", &batch)
                        .await?;
                    let prop = TableCommitProposal {
                        table_name: table_name.clone(),
                        branch: branch.to_string(),
                        expected_snapshot_id: snap.snapshot_id,
                        added_files,
                        removed_files: vec![],
                        is_append_only: true,
                    };
                    if self.governance.in_tx(&session.user) {
                        self.governance.buffer_tx_proposal(&session.user, prop);
                    } else {
                        self.catalog.commit_table(prop).await?;
                        let updated = self.catalog.get_table(&table_name).await?;
                        self.store.write_iceberg_metadata(&updated, branch).await?;
                    }
                }
                if let Some(src) = extract_primary_from_table(&query_sql) {
                    self.governance
                        .record_lineage(&src, &table_name, "INSERT SELECT", &session.user);
                }
                Ok(QueryExecutionResult {
                    command_tag: format!("INSERT 0 {count}"),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::BeginTx => {
                self.governance.begin_tx(&session.user);
                Ok(QueryExecutionResult {
                    command_tag: "BEGIN".into(),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::CommitTx => {
                let proposals = self
                    .governance
                    .take_tx_proposals(&session.user)
                    .unwrap_or_default();
                let n = proposals.len();
                if n > 0 {
                    let committed = self.catalog.commit_multi_table(proposals).await?;
                    for (tbl, _) in committed {
                        if let Ok(updated) = self.catalog.get_table(&tbl).await {
                            let _ = self.store.write_iceberg_metadata(&updated, branch).await;
                        }
                    }
                }
                Ok(QueryExecutionResult {
                    command_tag: "COMMIT".into(),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::RollbackTx => {
                let _ = self.governance.take_tx_proposals(&session.user);
                Ok(QueryExecutionResult {
                    command_tag: "ROLLBACK".into(),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::DropTable {
                table_name,
                if_exists,
            } => {
                if if_exists && self.catalog.get_table(&table_name).await.is_err() {
                    return Ok(QueryExecutionResult {
                        command_tag: "DROP TABLE".into(),
                        dag: None,
                        batch: RowBatch::default(),
                        stats: QueryExecutionStats::default(),
                    });
                }
                self.catalog.drop_table(&table_name).await?;
                Ok(QueryExecutionResult {
                    command_tag: "DROP TABLE".into(),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::DropView { name, if_exists } => {
                if let Ok(Some(v)) = self.catalog.get_view(&name).await {
                    let _ = self.catalog.drop_view(&name).await;
                    if v.materialized {
                        let _ = self.catalog.drop_table(&name).await;
                    }
                } else if !if_exists {
                    return Err(RustLakeError::Catalog(format!("view '{name}' not found")));
                }
                Ok(QueryExecutionResult {
                    command_tag: "DROP VIEW".into(),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::AlterRenameTable { old_name, new_name } => {
                self.catalog.rename_table(&old_name, &new_name).await?;
                if let Ok(updated) = self.catalog.get_table(&new_name).await {
                    let _ = self.store.write_iceberg_metadata(&updated, branch).await;
                }
                Ok(QueryExecutionResult {
                    command_tag: "ALTER TABLE".into(),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::TruncateTable { table_name } => {
                self.governance.check_access(session, &table_name, "DELETE")?;
                let _snap = self.catalog.truncate_table(&table_name, branch).await?;
                if let Ok(updated) = self.catalog.get_table(&table_name).await {
                    let _ = self.store.write_iceberg_metadata(&updated, branch).await;
                }
                Ok(QueryExecutionResult {
                    command_tag: "TRUNCATE TABLE".into(),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::CreateSchema {
                name,
                if_not_exists,
            } => {
                self.governance.create_schema(&name, if_not_exists)?;
                Ok(QueryExecutionResult {
                    command_tag: "CREATE SCHEMA".into(),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::DropSchema { name, if_exists } => {
                self.governance.drop_schema(&name, if_exists)?;
                Ok(QueryExecutionResult {
                    command_tag: "DROP SCHEMA".into(),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::CreateFunction {
                name,
                param_name,
                body_expr,
            } => {
                self.governance.register_udf(&name, &param_name, &body_expr);
                self.governance
                    .record_audit(&session.user, "CREATE FUNCTION", &name, "OK");
                Ok(QueryExecutionResult {
                    command_tag: "CREATE FUNCTION".into(),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::AlterAddColumn {
                table_name,
                column_name,
                data_type,
                default_value,
            } => {
                let fid = self
                    .catalog
                    .add_column(&table_name, column_name.clone(), data_type)
                    .await?;
                if let Some(dv) = default_value {
                    self.catalog
                        .set_column_default(&table_name, &column_name, dv)
                        .await?;
                }
                let updated = self.catalog.get_table(&table_name).await?;
                self.store.write_iceberg_metadata(&updated, branch).await?;
                Ok(QueryExecutionResult {
                    command_tag: format!("ALTER TABLE ADD COLUMN field_id={fid}"),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::AlterRenameColumn {
                table_name,
                old_name,
                new_name,
            } => {
                let fid = self
                    .catalog
                    .rename_column(&table_name, &old_name, &new_name)
                    .await?;
                let updated = self.catalog.get_table(&table_name).await?;
                self.store.write_iceberg_metadata(&updated, branch).await?;
                Ok(QueryExecutionResult {
                    command_tag: format!("ALTER TABLE RENAME COLUMN field_id={fid}"),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::AlterDropColumn {
                table_name,
                column_name,
                if_exists,
            } => {
                self.catalog
                    .drop_column(&table_name, &column_name, if_exists)
                    .await?;
                let updated = self.catalog.get_table(&table_name).await?;
                self.store.write_iceberg_metadata(&updated, branch).await?;
                Ok(QueryExecutionResult {
                    command_tag: "ALTER TABLE DROP COLUMN".into(),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::AlterColumnType {
                table_name,
                column_name,
                data_type,
            } => {
                self.catalog
                    .widen_column(&table_name, &column_name, data_type)
                    .await?;
                let updated = self.catalog.get_table(&table_name).await?;
                self.store.write_iceberg_metadata(&updated, branch).await?;
                Ok(QueryExecutionResult {
                    command_tag: "ALTER TABLE ALTER COLUMN TYPE".into(),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::CreateIndex { table_name, spec } => {
                let is_hnsw = spec.index_type == PuffinIndexType::Hnsw;
                let idx_col = spec.column.clone();
                self.catalog.add_index(&table_name, spec).await?;
                let updated = self.catalog.get_table(&table_name).await?;
                if is_hnsw && let Ok(snap) = updated.current_snapshot(branch) {
                    // Build & persist HNSW proximity graph sidecar for every Parquet file in table (Wave 8)!
                    for df in &snap.data_files {
                        if let Ok(fb) = self
                            .store
                            .read_data_file_with_dv(
                                &df.file_path,
                                df.dv_path.as_deref(),
                                &updated.schema,
                                None,
                            )
                            .await
                        {
                            let mut hnsw = rustlakedb_storage::hnsw::HnswIndex::new(8, 32);
                            for (row_idx, row) in fb.rows.iter().enumerate() {
                                let vec_opt = match row.get(&idx_col) {
                                    Some(ScalarValue::Json(serde_json::Value::Array(arr))) => {
                                        Some(arr.iter().filter_map(|v| v.as_f64()).collect::<Vec<_>>())
                                    }
                                    Some(ScalarValue::Utf8(s)) => {
                                        let t = s.trim().trim_start_matches('[').trim_end_matches(']');
                                        let v: Vec<f64> = t
                                            .split(',')
                                            .filter_map(|p| p.trim().parse::<f64>().ok())
                                            .collect();
                                        if v.is_empty() { None } else { Some(v) }
                                    }
                                    _ => None,
                                };
                                if let Some(v) = vec_opt
                                    && !v.is_empty()
                                {
                                    hnsw.insert(row_idx as u32, v);
                                }
                            }
                            let _ = self.store.write_hnsw_index(&df.file_path, &hnsw).await;
                        }
                    }
                }
                self.store.write_iceberg_metadata(&updated, branch).await?;
                Ok(QueryExecutionResult {
                    command_tag: "CREATE INDEX".into(),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::Insert {
                table_name,
                mut batch,
            } => {
                self.governance.check_access(session, &table_name, "INSERT")?;
                let meta = self.catalog.get_table(&table_name).await?;
                enforce_table_schema(&meta, &mut batch)?;
                let snap = meta.current_snapshot(branch)?;
                let count = batch.num_rows();
                let added_files = self
                    .write_partitioned_data_files(&meta, "part", &batch)
                    .await?;
                self.auto_build_hnsw_for_files(&meta, &added_files).await;
                let prop = TableCommitProposal {
                    table_name: table_name.clone(),
                    branch: branch.to_string(),
                    expected_snapshot_id: snap.snapshot_id,
                    added_files,
                    removed_files: vec![],
                    is_append_only: true,
                };
                if self.governance.in_tx(&session.user) {
                    self.governance.buffer_tx_proposal(&session.user, prop);
                } else {
                    self.catalog.commit_table(prop).await?;
                    let updated = self.catalog.get_table(&table_name).await?;
                    self.store.write_iceberg_metadata(&updated, branch).await?;
                }
                Ok(QueryExecutionResult {
                    command_tag: format!("INSERT 0 {count}"),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::Update {
                table_name,
                assignments,
                predicate,
            } => {
                // Iceberg v3 Merge-on-Read UPDATE:
                // 1) Mark old rows deleted in a NEW immutable snapshot-scoped Roaring Bitmap DV
                // 2) Write updated row versions to a new Parquet + Puffin file
                // 3) Commit new snapshot atomically via OCC (old snapshots stay 100% immutable!)
                let meta = self.catalog.get_table(&table_name).await?;
                let snap = meta.current_snapshot(branch)?;
                let mut updated_rows = Vec::new();
                let mut removed_files = Vec::new();
                let mut added_files = Vec::new();

                for df in &snap.data_files {
                    let mut dv = self
                        .store
                        .read_deletion_vector_at(df.dv_path.as_deref())
                        .await?;
                    let file_batch = self
                        .store
                        .read_data_file_with_dv(
                            &df.file_path,
                            df.dv_path.as_deref(),
                            &meta.schema,
                            None,
                        )
                        .await?;
                    let mut phys_idx: u32 = 0;
                    let mut changed = false;
                    for mut row in file_batch.rows {
                        while dv.contains(phys_idx) {
                            phys_idx += 1;
                        }
                        let matches = predicate
                            .as_ref()
                            .map(|p| eval_filter(&row, p))
                            .unwrap_or(true);
                        if matches {
                            dv.insert(phys_idx);
                            changed = true;
                            for (col, val) in &assignments {
                                row.insert(col.clone(), val.clone());
                            }
                            updated_rows.push(row);
                        }
                        phys_idx += 1;
                    }
                    if changed {
                        let new_dv_path = format!("{}.dv.{}.roaring", df.file_path, Uuid::new_v4());
                        self.store
                            .write_deletion_vector_at(&new_dv_path, &dv)
                            .await?;
                        removed_files.push(df.file_path.clone());
                        let mut updated_df = df.clone();
                        updated_df.dv_path = Some(new_dv_path);
                        updated_df.deleted_row_count = dv.len();
                        added_files.push(updated_df);
                    }
                }

                let updated_count = updated_rows.len();
                if updated_count > 0 {
                    let cols: Vec<String> = meta.schema.iter().map(|f| f.name.clone()).collect();
                    let new_batch = RowBatch::new(cols, updated_rows);
                    let file_path = format!("{table_name}/data/update-{}.parquet", Uuid::new_v4());
                    let entry = self
                        .store
                        .write_data_file(&file_path, &meta.schema, &new_batch)
                        .await?;
                    added_files.push(entry);
                    self.catalog
                        .commit_table(TableCommitProposal {
                            table_name: table_name.clone(),
                            branch: branch.to_string(),
                            expected_snapshot_id: snap.snapshot_id,
                            added_files,
                            removed_files,
                            is_append_only: false,
                        })
                        .await?;
                    let updated = self.catalog.get_table(&table_name).await?;
                    self.store.write_iceberg_metadata(&updated, branch).await?;
                }

                Ok(QueryExecutionResult {
                    command_tag: format!("UPDATE {updated_count}"),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::Delete {
                table_name,
                predicate,
            } => {
                let meta = self.catalog.get_table(&table_name).await?;
                let snap = meta.current_snapshot(branch)?;
                let mut total_deleted = 0usize;
                let mut removed_files = Vec::new();
                let mut added_files = Vec::new();

                for df in &snap.data_files {
                    let mut dv = self
                        .store
                        .read_deletion_vector_at(df.dv_path.as_deref())
                        .await?;
                    let file_batch = self
                        .store
                        .read_data_file_with_dv(
                            &df.file_path,
                            df.dv_path.as_deref(),
                            &meta.schema,
                            None,
                        )
                        .await?;
                    let mut phys_idx: u32 = 0;
                    let mut changed = false;
                    for row in &file_batch.rows {
                        while dv.contains(phys_idx) {
                            phys_idx += 1;
                        }
                        if eval_filter(row, &predicate) {
                            dv.insert(phys_idx);
                            total_deleted += 1;
                            changed = true;
                        }
                        phys_idx += 1;
                    }
                    if changed {
                        let new_dv_path = format!("{}.dv.{}.roaring", df.file_path, Uuid::new_v4());
                        self.store
                            .write_deletion_vector_at(&new_dv_path, &dv)
                            .await?;
                        removed_files.push(df.file_path.clone());
                        let mut updated_df = df.clone();
                        updated_df.dv_path = Some(new_dv_path);
                        updated_df.deleted_row_count = dv.len();
                        added_files.push(updated_df);
                    }
                }

                if !removed_files.is_empty() {
                    self.catalog
                        .commit_table(TableCommitProposal {
                            table_name: table_name.clone(),
                            branch: branch.to_string(),
                            expected_snapshot_id: snap.snapshot_id,
                            added_files,
                            removed_files,
                            is_append_only: false,
                        })
                        .await?;
                    let updated = self.catalog.get_table(&table_name).await?;
                    self.store.write_iceberg_metadata(&updated, branch).await?;
                }

                Ok(QueryExecutionResult {
                    command_tag: format!("DELETE {total_deleted}"),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::CompactTable { table_name } => {
                // Selective Partition-Aware Streaming Arrow Compaction (Iceberg RewriteDataFiles):
                // - Leaves healthy files (min_file_bytes..=max_file_bytes, low delete ratio) untouched
                // - Bin-packs small streaming files AND splits oversized/skewed files to target_file_bytes
                // - Materializes Iceberg v3 Deletion Vectors in columnar Arrow (zero row-map materialization)
                // - Commits via non-conflicting Iceberg RewriteFiles OCC alongside concurrent streaming appends!
                let meta = self.catalog.get_table(&table_name).await?;
                let snap = meta.current_snapshot(branch)?;
                if snap.data_files.is_empty() {
                    return Ok(QueryExecutionResult {
                        command_tag: "COMPACT 0->0".into(),
                        dag: None,
                        batch: RowBatch::default(),
                        stats: QueryExecutionStats::default(),
                    });
                }

                let policy = CompactionPolicy::from_env();
                let selection = select_compaction_candidates(snap, &policy, true);
                if selection.total_candidate_files == 0 {
                    return Ok(QueryExecutionResult {
                        command_tag: format!("COMPACT 0->0 (skipped {})", selection.skipped_healthy_files),
                        dag: None,
                        batch: RowBatch::default(),
                        stats: QueryExecutionStats::default(),
                    });
                }

                let mut removed_paths = Vec::with_capacity(selection.total_candidate_files);
                let mut added_files = Vec::new();
                let run_id = Uuid::new_v4();

                for (gidx, (pv, group_files)) in selection.groups.into_iter().enumerate() {
                    let file_specs: Vec<(String, Option<String>)> = group_files
                        .iter()
                        .map(|df| {
                            removed_paths.push(df.file_path.clone());
                            (df.file_path.clone(), df.dv_path.clone())
                        })
                        .collect();
                    let prefix = format!("compacted-{run_id}-p{gidx}");
                    let new_entries = self
                        .store
                        .compact_arrow_files_to_target_size(
                            &table_name,
                            &prefix,
                            &file_specs,
                            &pv,
                            policy.target_file_bytes,
                        )
                        .await?;
                    added_files.extend(new_entries);
                }

                let new_count = added_files.len();
                let old_count = removed_paths.len();
                self.auto_build_hnsw_for_files(&meta, &added_files).await;
                self.catalog
                    .commit_table(TableCommitProposal {
                        table_name: table_name.clone(),
                        branch: branch.to_string(),
                        expected_snapshot_id: snap.snapshot_id,
                        added_files,
                        removed_files: removed_paths,
                        is_append_only: false,
                    })
                    .await?;
                let updated = self.catalog.get_table(&table_name).await?;
                self.store.write_iceberg_metadata(&updated, branch).await?;
                self.governance.record_compaction(old_count as u64);

                let tag = if selection.skipped_healthy_files == 0 {
                    format!("COMPACT {old_count}->{new_count}")
                } else {
                    format!(
                        "COMPACT {old_count}->{new_count} (skipped {})",
                        selection.skipped_healthy_files
                    )
                };
                Ok(QueryExecutionResult {
                    command_tag: tag,
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::VacuumTable {
                table_name,
                keep_last,
            } => {
                // Standard Iceberg ExpireSnapshots safety: capture files referenced BEFORE expiry
                // so we delete ONLY files that belonged to expired snapshots (never deleting
                // brand-new in-flight uncommitted Parquet files from concurrent writers!).
                let pre_referenced = self
                    .catalog
                    .get_table(&table_name)
                    .await?
                    .referenced_file_paths();
                let expired = self.catalog.expire_snapshots(&table_name, keep_last).await?;
                let meta = self.catalog.get_table(&table_name).await?;
                let referenced = meta.referenced_file_paths();

                let mut deleted_files = 0usize;
                for p in pre_referenced {
                    if !referenced.contains(&p) {
                        if p.ends_with(".parquet") {
                            let _ = self.store.delete_data_file(&p).await;
                            deleted_files += 1;
                        } else if p.ends_with(".roaring") {
                            let _ = self.store.delete_object(&p).await;
                            deleted_files += 1;
                        }
                    }
                }

                Ok(QueryExecutionResult {
                    command_tag: format!("VACUUM expired={expired} deleted_files={deleted_files}"),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::ShowTables => {
                let tables = self.catalog.list_tables().await?;
                let rows = tables
                    .into_iter()
                    .map(|t| BTreeMap::from([("table_name".to_string(), ScalarValue::Utf8(t))]))
                    .collect();
                Ok(QueryExecutionResult {
                    command_tag: "SHOW TABLES".into(),
                    dag: None,
                    batch: RowBatch::new(vec!["table_name".into()], rows),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::InformationSchemaTables => {
                let tables = self.catalog.list_tables().await?;
                let rows: Vec<_> = tables
                    .into_iter()
                    .map(|t| {
                        BTreeMap::from([
                            ("table_schema".to_string(), ScalarValue::Utf8("public".into())),
                            ("table_name".to_string(), ScalarValue::Utf8(t)),
                            (
                                "table_type".to_string(),
                                ScalarValue::Utf8("BASE TABLE (ICEBERG V3)".into()),
                            ),
                        ])
                    })
                    .collect();
                let count = rows.len();
                Ok(QueryExecutionResult {
                    command_tag: format!("SELECT {count}"),
                    dag: None,
                    batch: RowBatch::new(
                        vec![
                            "table_schema".into(),
                            "table_name".into(),
                            "table_type".into(),
                        ],
                        rows,
                    ),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::InformationSchemaColumns => {
                let tables = self.catalog.list_tables().await?;
                let mut rows = Vec::new();
                for tbl in tables {
                    if let Ok(meta) = self.catalog.get_table(&tbl).await {
                        for col in meta.schema {
                            rows.push(BTreeMap::from([
                                ("table_name".to_string(), ScalarValue::Utf8(tbl.clone())),
                                ("column_name".to_string(), ScalarValue::Utf8(col.name)),
                                (
                                    "data_type".to_string(),
                                    ScalarValue::Utf8(format!("{:?}", col.data_type)),
                                ),
                            ]));
                        }
                    }
                }
                let count = rows.len();
                Ok(QueryExecutionResult {
                    command_tag: format!("SELECT {count}"),
                    dag: None,
                    batch: RowBatch::new(
                        vec!["table_name".into(), "column_name".into(), "data_type".into()],
                        rows,
                    ),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::CurrentDatabase => {
                let rows = vec![BTreeMap::from([(
                    "current_database".to_string(),
                    ScalarValue::Utf8("rustlakedb".into()),
                )])];
                Ok(QueryExecutionResult {
                    command_tag: "SELECT 1".into(),
                    dag: None,
                    batch: RowBatch::new(vec!["current_database".into()], rows),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::CurrentSchema => {
                let rows = vec![BTreeMap::from([(
                    "current_schema".to_string(),
                    ScalarValue::Utf8("public".into()),
                )])];
                Ok(QueryExecutionResult {
                    command_tag: "SELECT 1".into(),
                    dag: None,
                    batch: RowBatch::new(vec!["current_schema".into()], rows),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::CreateBranch {
                table_name,
                from_branch,
                new_branch,
            } => {
                let snap_id = self
                    .catalog
                    .create_branch(&table_name, &from_branch, &new_branch)
                    .await?;
                Ok(QueryExecutionResult {
                    command_tag: format!("CREATE BRANCH {new_branch}@{snap_id}"),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::MergeBranch {
                table_name,
                source_branch,
                target_branch,
            } => {
                let _snap_id = self
                    .catalog
                    .merge_branch(&table_name, &source_branch, &target_branch)
                    .await?;
                Ok(QueryExecutionResult {
                    command_tag: "MERGE 1".into(),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::RestoreTable {
                table_name,
                snapshot_id,
                timestamp_ms,
            } => {
                self.governance.check_access(session, &table_name, "UPDATE")?;
                let meta = self.catalog.get_table(&table_name).await?;
                let target_snap = if let Some(sid) = snapshot_id {
                    sid
                } else if let Some(ts) = timestamp_ms {
                    meta.snapshot_at_timestamp(ts)?.snapshot_id
                } else {
                    return Err(RustLakeError::Plan(
                        "RESTORE TABLE requires VERSION or TIMESTAMP".into(),
                    ));
                };
                let new_snap = self
                    .catalog
                    .restore_table(&table_name, branch, target_snap)
                    .await?;
                let updated = self.catalog.get_table(&table_name).await?;
                self.store.write_iceberg_metadata(&updated, branch).await?;
                self.governance
                    .record_audit(&session.user, "RESTORE TABLE", &table_name, "OK");
                Ok(QueryExecutionResult {
                    command_tag: format!("RESTORE TABLE {table_name} TO {target_snap} (snapshot={new_snap})"),
                    dag: None,
                    batch: RowBatch::new(
                        vec!["table_name".into(), "restored_from".into(), "new_snapshot_id".into()],
                        vec![BTreeMap::from([
                            ("table_name".into(), ScalarValue::Utf8(table_name)),
                            ("restored_from".into(), ScalarValue::Int64(target_snap as i64)),
                            ("new_snapshot_id".into(), ScalarValue::Int64(new_snap as i64)),
                        ])],
                    ),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::ShowSnapshots { table_name } => {
                let meta = self.catalog.get_table(&table_name).await?;
                let cols = vec![
                    "snapshot_id".into(),
                    "parent_snapshot_id".into(),
                    "timestamp_ms".into(),
                    "file_count".into(),
                    "row_count".into(),
                    "operation".into(),
                ];
                let rows: Vec<BTreeMap<String, ScalarValue>> = meta
                    .snapshots
                    .values()
                    .map(|s| {
                        let rc: u64 = s.data_files.iter().map(|f| f.row_count).sum();
                        let op = s
                            .summary
                            .get("operation")
                            .cloned()
                            .unwrap_or_else(|| "append".into());
                        BTreeMap::from([
                            ("snapshot_id".into(), ScalarValue::Int64(s.snapshot_id as i64)),
                            (
                                "parent_snapshot_id".into(),
                                s.parent_snapshot_id
                                    .map(|p| ScalarValue::Int64(p as i64))
                                    .unwrap_or(ScalarValue::Null),
                            ),
                            ("timestamp_ms".into(), ScalarValue::Int64(s.timestamp_ms as i64)),
                            ("file_count".into(), ScalarValue::Int64(s.data_files.len() as i64)),
                            ("row_count".into(), ScalarValue::Int64(rc as i64)),
                            ("operation".into(), ScalarValue::Utf8(op)),
                        ])
                    })
                    .collect();
                let n = rows.len();
                Ok(QueryExecutionResult {
                    command_tag: format!("SELECT {n}"),
                    dag: None,
                    batch: RowBatch::new(cols, rows),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::AlterSetTags { table_name, tags } => {
                self.governance
                    .require_security_admin(session, "SET TAGS", &table_name)?;
                self.catalog.set_table_tags(&table_name, tags.clone()).await?;
                self.governance
                    .record_audit(&session.user, "SET TAGS", &table_name, "OK");
                let _ = self
                    .catalog
                    .apply_governance(rustlakedb_catalog::GovernanceOp::RecordAudit(
                        security::make_persisted_audit(session, "SET TAGS", &table_name, "OK", "SQL"),
                    ))
                    .await;
                Ok(QueryExecutionResult {
                    command_tag: format!("ALTER TABLE SET TAGS ({})", tags.len()),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::ShowTags { table_name } => {
                let tables = match table_name {
                    Some(t) => vec![t],
                    None => self.catalog.list_tables().await?,
                };
                let cols = vec!["table_name".into(), "tag_key".into(), "tag_value".into()];
                let mut rows = Vec::new();
                for t in tables {
                    if let Ok(meta) = self.catalog.get_table(&t).await {
                        for (k, v) in meta.tags {
                            rows.push(BTreeMap::from([
                                ("table_name".into(), ScalarValue::Utf8(meta.table_name.clone())),
                                ("tag_key".into(), ScalarValue::Utf8(k)),
                                ("tag_value".into(), ScalarValue::Utf8(v)),
                            ]));
                        }
                    }
                }
                let n = rows.len();
                Ok(QueryExecutionResult {
                    command_tag: format!("SELECT {n}"),
                    dag: None,
                    batch: RowBatch::new(cols, rows),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::AnalyzeTable { table_name } => {
                Box::pin(self.exec_analyze_table(table_name, branch, session)).await
            }
            PlannedCommand::CopyTo {
                query_sql,
                target_path,
                format,
            } => {
                Box::pin(self.exec_copy_to(query_sql, target_path, format, branch, session)).await
            }
            PlannedCommand::ServerVersion => {
                let rows = vec![BTreeMap::from([(
                    "version".to_string(),
                    ScalarValue::Utf8(format!(
                        "RustLakeDB {} (PostgreSQL 16 compatible, Apache Iceberg v3)",
                        env!("CARGO_PKG_VERSION")
                    )),
                )])];
                Ok(QueryExecutionResult {
                    command_tag: "SELECT 1".into(),
                    dag: None,
                    batch: RowBatch::new(vec!["version".into()], rows),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::NoOp(tag) => Ok(QueryExecutionResult {
                command_tag: tag,
                dag: None,
                batch: RowBatch::default(),
                stats: QueryExecutionStats::default(),
            }),
            PlannedCommand::AlterClusterBy {
                table_name,
                columns,
            } => {
                self.catalog.set_cluster_by(&table_name, columns.clone()).await?;
                self.governance.record_audit(
                    &session.user,
                    "ALTER CLUSTER BY",
                    &table_name,
                    "OK",
                );
                Ok(QueryExecutionResult {
                    command_tag: format!("ALTER TABLE CLUSTER BY ({})", columns.join(",")),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::CopyFrom {
                table_name,
                source_path,
                format,
                on_error_continue,
            } => {
                self.governance.check_access(session, &table_name, "INSERT")?;
                let (local_tmp_guard, clean_path): (Option<std::path::PathBuf>, String) =
                    if source_path.starts_with("s3://")
                        || source_path.starts_with("gs://")
                        || source_path.starts_with("az://")
                    {
                        let (scheme_bucket, obj_key) = split_cloud_uri(&source_path)?;
                        let cloud_store = IcebergObjectStore::from_uri(&scheme_bucket)?;
                        let bytes = cloud_store.get_raw_bytes(&obj_key).await?;
                        let tmp = std::env::temp_dir()
                            .join(format!("rldb-copyfrom-{}.dat", Uuid::new_v4()));
                        std::fs::write(&tmp, &bytes)?;
                        let p = tmp.to_string_lossy().to_string();
                        (Some(tmp), p)
                    } else {
                        (
                            None,
                            source_path
                                .strip_prefix("file://")
                                .unwrap_or(&source_path)
                                .to_string(),
                        )
                    };
                let (loaded, dlq) = match format {
                    CopyFormat::Json => {
                        let raw = std::fs::read_to_string(&clean_path).map_err(|e| {
                            RustLakeError::Execution(format!("COPY read '{clean_path}': {e}"))
                        })?;
                        self.ingest_ndjson(&table_name, branch, &raw, on_error_continue)
                            .await?
                    }
                    CopyFormat::Csv => {
                        let raw = std::fs::read_to_string(&clean_path).map_err(|e| {
                            RustLakeError::Execution(format!("COPY CSV read '{clean_path}': {e}"))
                        })?;
                        self.ingest_csv(&table_name, branch, &raw, on_error_continue)
                            .await?
                    }
                    CopyFormat::Parquet => {
                        let meta = self.catalog.get_table(&table_name).await?;
                        let snap = meta.current_snapshot(branch)?;
                        let mut batch =
                            rustlakedb_storage::read_external_parquet(std::path::Path::new(
                                &clean_path,
                            ))?;
                        enforce_table_schema(&meta, &mut batch)?;
                        let count = batch.num_rows();
                        if count > 0 {
                            let file_path =
                                format!("{table_name}/data/copy-{}.parquet", Uuid::new_v4());
                            let entry = self
                                .store
                                .write_data_file(&file_path, &meta.schema, &batch)
                                .await?;
                            self.catalog
                                .commit_table(TableCommitProposal {
                                    table_name: table_name.clone(),
                                    branch: branch.to_string(),
                                    expected_snapshot_id: snap.snapshot_id,
                                    added_files: vec![entry],
                                    removed_files: vec![],
                                    is_append_only: true,
                                })
                                .await?;
                            let updated = self.catalog.get_table(&table_name).await?;
                            self.store.write_iceberg_metadata(&updated, branch).await?;
                        }
                        (count, 0)
                    }
                };
                if let Some(tmp) = local_tmp_guard {
                    let _ = std::fs::remove_file(tmp);
                }
                self.governance
                    .record_lineage(&source_path, &table_name, "COPY FROM", &session.user);
                self.governance
                    .record_audit(&session.user, "COPY", &table_name, "OK");
                let tag = if dlq > 0 {
                    format!("COPY {loaded} (dlq={dlq})")
                } else {
                    format!("COPY {loaded}")
                };
                Ok(QueryExecutionResult {
                    command_tag: tag,
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::MergeInto {
                target_table,
                source_table,
                source_subquery,
                target_key,
                source_key,
                when_matched_delete,
                when_matched_delete_cond,
                when_matched_updates,
                when_matched_update_cond,
                when_not_matched_insert,
                when_not_matched_insert_cond,
            } => {
                if !source_table.is_empty() {
                    self.governance
                        .check_access(session, &source_table, "SELECT")?;
                }
                self.governance
                    .check_access(session, &target_table, "UPDATE")?;

                let mut src_index: HashMap<String, BTreeMap<String, ScalarValue>> = HashMap::new();
                if let Some(sub_sql) = source_subquery {
                    let sub_res =
                        Box::pin(self.execute_sql_with_session(&sub_sql, branch, session)).await?;
                    for row in sub_res.batch.rows {
                        if let Some(k) = row.get(&source_key).and_then(|v| v.to_pg_text()) {
                            src_index.insert(k, row);
                        }
                    }
                } else {
                    let src_meta = self.catalog.get_table(&source_table).await?;
                    let src_snap = src_meta.current_snapshot(branch)?;
                    for df in &src_snap.data_files {
                        let b = self
                            .store
                            .read_data_file_with_dv(
                                &df.file_path,
                                df.dv_path.as_deref(),
                                &src_meta.schema,
                                None,
                            )
                            .await?;
                        for row in b.rows {
                            if let Some(k) = row.get(&source_key).and_then(|v| v.to_pg_text()) {
                                src_index.insert(k, row);
                            }
                        }
                    }
                }

                let tgt_meta = self.catalog.get_table(&target_table).await?;
                let tgt_snap = tgt_meta.current_snapshot(branch)?;
                let mut matched_keys = std::collections::HashSet::new();
                let mut new_rows: Vec<BTreeMap<String, ScalarValue>> = Vec::new();
                let mut removed_files = Vec::new();
                let mut added_files = Vec::new();
                let mut affected = 0usize;

                for df in &tgt_snap.data_files {
                    let mut dv = self
                        .store
                        .read_deletion_vector_at(df.dv_path.as_deref())
                        .await?;
                    let file_batch = self
                        .store
                        .read_data_file_with_dv(
                            &df.file_path,
                            df.dv_path.as_deref(),
                            &tgt_meta.schema,
                            None,
                        )
                        .await?;
                    let mut phys_idx: u32 = 0;
                    let mut changed = false;
                    for mut row in file_batch.rows {
                        while dv.contains(phys_idx) {
                            phys_idx += 1;
                        }
                        if let Some(k) = row.get(&target_key).and_then(|v| v.to_pg_text())
                            && let Some(src_row) = src_index.get(&k)
                        {
                            matched_keys.insert(k);
                            let do_delete = when_matched_delete
                                && eval_merge_cond(
                                    when_matched_delete_cond.as_deref(),
                                    src_row,
                                    &row,
                                );
                            let do_update = !do_delete
                                && (!when_matched_updates.is_empty() || !when_matched_delete)
                                && eval_merge_cond(
                                    when_matched_update_cond.as_deref(),
                                    src_row,
                                    &row,
                                );
                            if do_delete {
                                dv.insert(phys_idx);
                                changed = true;
                                affected += 1;
                            } else if do_update {
                                dv.insert(phys_idx);
                                changed = true;
                                affected += 1;
                                if when_matched_updates.is_empty() {
                                    for f in &tgt_meta.schema {
                                        if let Some(sv) = src_row.get(&f.name) {
                                            row.insert(f.name.clone(), sv.clone());
                                        }
                                    }
                                } else {
                                    for (lhs, rhs) in &when_matched_updates {
                                        if let Some(sv) = src_row.get(rhs) {
                                            row.insert(lhs.clone(), sv.clone());
                                        }
                                    }
                                }
                                new_rows.push(row);
                            }
                        }
                        phys_idx += 1;
                    }
                    if changed {
                        let new_dv_path = format!("{}.dv.{}.roaring", df.file_path, Uuid::new_v4());
                        self.store
                            .write_deletion_vector_at(&new_dv_path, &dv)
                            .await?;
                        removed_files.push(df.file_path.clone());
                        let mut updated_df = df.clone();
                        updated_df.dv_path = Some(new_dv_path);
                        updated_df.deleted_row_count = dv.len();
                        added_files.push(updated_df);
                    }
                }

                if when_not_matched_insert {
                    for (k, src_row) in src_index {
                        if !matched_keys.contains(&k)
                            && eval_merge_cond(
                                when_not_matched_insert_cond.as_deref(),
                                &src_row,
                                &BTreeMap::new(),
                            )
                        {
                            let mut ins_row = BTreeMap::new();
                            for f in &tgt_meta.schema {
                                ins_row.insert(
                                    f.name.clone(),
                                    src_row
                                        .get(&f.name)
                                        .cloned()
                                        .unwrap_or(ScalarValue::Null),
                                );
                            }
                            new_rows.push(ins_row);
                            affected += 1;
                        }
                    }
                }

                if !new_rows.is_empty() {
                    let cols: Vec<String> =
                        tgt_meta.schema.iter().map(|f| f.name.clone()).collect();
                    let batch = RowBatch::new(cols, new_rows);
                    let path = format!("{target_table}/data/merge-{}.parquet", Uuid::new_v4());
                    let entry = self
                        .store
                        .write_data_file(&path, &tgt_meta.schema, &batch)
                        .await?;
                    added_files.push(entry);
                }

                if !added_files.is_empty() || !removed_files.is_empty() {
                    self.catalog
                        .commit_table(TableCommitProposal {
                            table_name: target_table.clone(),
                            branch: branch.to_string(),
                            expected_snapshot_id: tgt_snap.snapshot_id,
                            added_files,
                            removed_files,
                            is_append_only: false,
                        })
                        .await?;
                    let updated = self.catalog.get_table(&target_table).await?;
                    self.store.write_iceberg_metadata(&updated, branch).await?;
                }

                self.governance
                    .record_audit(&session.user, "MERGE", &target_table, "OK");
                Ok(QueryExecutionResult {
                    command_tag: format!("MERGE {affected}"),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::OptimizeTable { table_name } => {
                // Wave 4 Liquid / Multi-Column Clustering + Dynamic Query-Driven JSON Re-Shredding!
                let meta = self.catalog.get_table(&table_name).await?;
                let snap = meta.current_snapshot(branch)?;
                let old_paths: Vec<String> =
                    snap.data_files.iter().map(|f| f.file_path.clone()).collect();
                if old_paths.is_empty() {
                    return Ok(QueryExecutionResult {
                        command_tag: "OPTIMIZE 0->0".into(),
                        dag: None,
                        batch: RowBatch::default(),
                        stats: QueryExecutionStats::default(),
                    });
                }

                let mut live_rows = Vec::new();
                for df in &snap.data_files {
                    let b = self
                        .store
                        .read_data_file_with_dv(
                            &df.file_path,
                            df.dv_path.as_deref(),
                            &meta.schema,
                            None,
                        )
                        .await?;
                    live_rows.extend(b.rows);
                }

                // Sort along `cluster_by` columns (or primary column) for tight non-overlapping Zone Maps!
                let cluster_cols: Vec<String> = if !meta.cluster_by.is_empty() {
                    meta.cluster_by.clone()
                } else {
                    meta.schema
                        .first()
                        .map(|f| vec![f.name.clone()])
                        .unwrap_or_default()
                };
                if !cluster_cols.is_empty() {
                    live_rows.sort_by(|a, b| {
                        for col in &cluster_cols {
                            let va = a.get(col).unwrap_or(&ScalarValue::Null);
                            let vb = b.get(col).unwrap_or(&ScalarValue::Null);
                            let ord = cmp_scalar_values(va, vb);
                            if ord != std::cmp::Ordering::Equal {
                                return ord;
                            }
                        }
                        std::cmp::Ordering::Equal
                    });
                }

                // Promote hot queried JSON paths into shredded Parquet sub-columns!
                let hot_paths = self.governance.hot_json_paths_for(&table_name);
                if !hot_paths.is_empty() {
                    let _ = self
                        .catalog
                        .set_shredded_paths(&table_name, hot_paths.clone())
                        .await;
                }

                let cols: Vec<String> = meta.schema.iter().map(|f| f.name.clone()).collect();
                let policy = CompactionPolicy::from_env();
                let total_bytes: u64 = snap.data_files.iter().map(|f| f.byte_size).sum();
                let target_chunks = total_bytes.div_ceil(policy.target_file_bytes.max(1)) as usize;
                let num_chunks = if live_rows.len() >= 16 {
                    target_chunks.max(4)
                } else {
                    1
                };
                let chunk_size = std::cmp::max(1, live_rows.len().div_ceil(num_chunks));
                let mut added_files = Vec::new();

                for (ci, chunk) in live_rows.chunks(chunk_size).enumerate() {
                    let batch = RowBatch::new(cols.clone(), chunk.to_vec());
                    let path = format!(
                        "{table_name}/data/clustered-{}-{ci:02}.parquet",
                        Uuid::new_v4()
                    );
                    let entry = self
                        .store
                        .write_data_file_with_shred_paths(&path, &meta.schema, &batch, &hot_paths)
                        .await?;
                    added_files.push(entry);
                }

                let new_count = added_files.len();
                let old_count = old_paths.len();
                self.catalog
                    .commit_table(TableCommitProposal {
                        table_name: table_name.clone(),
                        branch: branch.to_string(),
                        expected_snapshot_id: snap.snapshot_id,
                        added_files,
                        removed_files: old_paths,
                        is_append_only: false,
                    })
                    .await?;
                let updated = self.catalog.get_table(&table_name).await?;
                self.store.write_iceberg_metadata(&updated, branch).await?;
                self.governance.record_compaction(old_count as u64);
                Ok(QueryExecutionResult {
                    command_tag: format!(
                        "OPTIMIZE {old_count}->{new_count} clustered_by=({}) shredded={}",
                        cluster_cols.join(","),
                        hot_paths.len()
                    ),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::CreateView {
                name,
                query_sql,
                materialized,
            } => {
                let source_table = extract_primary_from_table(&query_sql);
                let last_source_snapshot_id = match source_table.as_deref() {
                    Some(tbl) => self
                        .catalog
                        .get_table(tbl)
                        .await
                        .ok()
                        .and_then(|m| m.current_snapshot(branch).ok().map(|s| s.snapshot_id)),
                    None => None,
                };
                let def = ViewDefinition {
                    name: name.clone(),
                    query_sql: query_sql.clone(),
                    materialized,
                    last_refreshed_ms: security::epoch_ms(),
                    source_table,
                    last_source_snapshot_id,
                };
                self.catalog.create_view(def).await?;
                if materialized {
                    let rows_mat = self
                        .materialize_view_table(&name, &query_sql, branch, session)
                        .await?;
                    Ok(QueryExecutionResult {
                        command_tag: format!("CREATE MATERIALIZED VIEW ({rows_mat} rows)"),
                        dag: None,
                        batch: RowBatch::default(),
                        stats: QueryExecutionStats::default(),
                    })
                } else {
                    Ok(QueryExecutionResult {
                        command_tag: "CREATE VIEW".into(),
                        dag: None,
                        batch: RowBatch::default(),
                        stats: QueryExecutionStats::default(),
                    })
                }
            }
            PlannedCommand::RefreshMaterializedView { name } => {
                let mut def = self
                    .catalog
                    .get_view(&name)
                    .await?
                    .ok_or_else(|| RustLakeError::Catalog(format!("view '{name}' not found")))?;

                // Wave 8 True Incremental Materialized View Refresh (Iceberg v3 Snapshot Watermark):
                // If the base table is append-only since `last_source_snapshot_id` and the MV is a
                // simple projection/filter (no GROUP BY), process ONLY the newly added delta Parquet files!
                let is_simple_append_mv = !def.query_sql.to_uppercase().contains("GROUP BY")
                    && !def.query_sql.to_uppercase().contains(" JOIN ");
                if is_simple_append_mv
                    && let (Some(src_tbl), Some(prev_snap_id)) =
                        (&def.source_table, def.last_source_snapshot_id)
                    && let Ok(src_meta) = self.catalog.get_table(src_tbl).await
                    && let (Ok(old_snap), Ok(cur_snap)) = (
                        src_meta.snapshot_at_version(prev_snap_id),
                        src_meta.current_snapshot(branch),
                    )
                {
                    let old_paths: std::collections::HashSet<&str> = old_snap
                        .data_files
                        .iter()
                        .map(|f| f.file_path.as_str())
                        .collect();
                    let all_old_still_present = old_paths.iter().all(|p| {
                        cur_snap
                            .data_files
                            .iter()
                            .any(|f| f.file_path.as_str() == *p)
                    });
                    if all_old_still_present {
                        let delta_files: Vec<_> = cur_snap
                            .data_files
                            .iter()
                            .filter(|f| !old_paths.contains(f.file_path.as_str()))
                            .cloned()
                            .collect();
                        let delta_count = delta_files.len();
                        let mut delta_rows_appended = 0usize;
                        if delta_count > 0 {
                            let mv_meta = self.catalog.get_table(&name).await?;
                            let mv_snap = mv_meta.current_snapshot(branch)?;
                            let mut combined_delta = Vec::new();
                            for df in &delta_files {
                                let fb = self
                                    .store
                                    .read_data_file_with_dv(
                                        &df.file_path,
                                        df.dv_path.as_deref(),
                                        &src_meta.schema,
                                        None,
                                    )
                                    .await?;
                                combined_delta.extend(fb.rows);
                            }
                            // Apply MV projection columns from mv_meta.schema
                            let mv_cols: Vec<String> =
                                mv_meta.schema.iter().map(|f| f.name.clone()).collect();
                            let projected: Vec<BTreeMap<String, ScalarValue>> = combined_delta
                                .into_iter()
                                .map(|r| {
                                    mv_cols
                                        .iter()
                                        .map(|c| {
                                            (
                                                c.clone(),
                                                r.get(c).cloned().unwrap_or(ScalarValue::Null),
                                            )
                                        })
                                        .collect()
                                })
                                .collect();
                            delta_rows_appended = projected.len();
                            if delta_rows_appended > 0 {
                                let delta_batch = RowBatch::new(mv_cols, projected);
                                let path = format!("{name}/data/mv-delta-{}.parquet", Uuid::new_v4());
                                let entry = self
                                    .store
                                    .write_data_file(&path, &mv_meta.schema, &delta_batch)
                                    .await?;
                                self.catalog
                                    .commit_table(TableCommitProposal {
                                        table_name: name.clone(),
                                        branch: branch.to_string(),
                                        expected_snapshot_id: mv_snap.snapshot_id,
                                        added_files: vec![entry],
                                        removed_files: vec![],
                                        is_append_only: true,
                                    })
                                    .await?;
                                let updated = self.catalog.get_table(&name).await?;
                                self.store.write_iceberg_metadata(&updated, branch).await?;
                            }
                        }
                        def.last_source_snapshot_id = Some(cur_snap.snapshot_id);
                        def.last_refreshed_ms = security::epoch_ms();
                        let _ = self.catalog.create_view(def).await;
                        return Ok(QueryExecutionResult {
                            command_tag: format!(
                                "REFRESH MATERIALIZED VIEW INCREMENTAL (+{delta_rows_appended} rows, {delta_count} delta files)"
                            ),
                            dag: None,
                            batch: RowBatch::default(),
                            stats: QueryExecutionStats::default(),
                        });
                    }
                }

                let rows_mat = self
                    .materialize_view_table(&name, &def.query_sql, branch, session)
                    .await?;
                if let Some(ref src_tbl) = def.source_table
                    && let Ok(src_meta) = self.catalog.get_table(src_tbl).await
                    && let Ok(cur_snap) = src_meta.current_snapshot(branch)
                {
                    def.last_source_snapshot_id = Some(cur_snap.snapshot_id);
                    def.last_refreshed_ms = security::epoch_ms();
                    let _ = self.catalog.create_view(def).await;
                }
                Ok(QueryExecutionResult {
                    command_tag: format!("REFRESH MATERIALIZED VIEW ({rows_mat} rows)"),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::CreateRole { role } => {
                self.governance
                    .require_security_admin(session, "CREATE ROLE", &role)?;
                self.governance.create_role(&role);
                let _ = self
                    .catalog
                    .apply_governance(rustlakedb_catalog::GovernanceOp::CreateRole(role.clone()))
                    .await;
                self.governance
                    .record_audit(&session.user, "CREATE ROLE", &role, "OK");
                let _ = self
                    .catalog
                    .apply_governance(rustlakedb_catalog::GovernanceOp::RecordAudit(
                        security::make_persisted_audit(session, "CREATE ROLE", &role, "OK", "SQL"),
                    ))
                    .await;
                Ok(QueryExecutionResult {
                    command_tag: "CREATE ROLE".into(),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::Grant {
                privilege,
                table_name,
                role,
            } => {
                self.governance
                    .require_security_admin(session, "GRANT", &format!("{table_name} TO {role}"))?;
                self.governance.grant(&role, &table_name, &privilege);
                let _ = self
                    .catalog
                    .apply_governance(rustlakedb_catalog::GovernanceOp::Grant {
                        role: role.clone(),
                        table: table_name.clone(),
                        privilege: privilege.clone(),
                    })
                    .await;
                let action = format!("GRANT {privilege}");
                let target = format!("{table_name} TO {role}");
                self.governance
                    .record_audit(&session.user, &action, &target, "OK");
                let _ = self
                    .catalog
                    .apply_governance(rustlakedb_catalog::GovernanceOp::RecordAudit(
                        security::make_persisted_audit(session, &action, &target, "OK", "SQL"),
                    ))
                    .await;
                Ok(QueryExecutionResult {
                    command_tag: "GRANT".into(),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::Revoke {
                privilege,
                table_name,
                role,
            } => {
                self.governance.require_security_admin(
                    session,
                    "REVOKE",
                    &format!("{table_name} FROM {role}"),
                )?;
                self.governance.revoke(&role, &table_name, &privilege);
                let _ = self
                    .catalog
                    .apply_governance(rustlakedb_catalog::GovernanceOp::Revoke {
                        role: role.clone(),
                        table: table_name.clone(),
                        privilege: privilege.clone(),
                    })
                    .await;
                let action = format!("REVOKE {privilege}");
                let target = format!("{table_name} FROM {role}");
                self.governance
                    .record_audit(&session.user, &action, &target, "OK");
                let _ = self
                    .catalog
                    .apply_governance(rustlakedb_catalog::GovernanceOp::RecordAudit(
                        security::make_persisted_audit(session, &action, &target, "OK", "SQL"),
                    ))
                    .await;
                Ok(QueryExecutionResult {
                    command_tag: "REVOKE".into(),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::GrantRole {
                parent_role,
                child_role,
            } => {
                let target = format!("{parent_role} TO {child_role}");
                self.governance
                    .require_security_admin(session, "GRANT ROLE", &target)?;
                self.governance
                    .grant_role_to_role(&parent_role, &child_role);
                let _ = self
                    .catalog
                    .apply_governance(rustlakedb_catalog::GovernanceOp::GrantRoleToRole {
                        parent_role,
                        child_role,
                    })
                    .await;
                self.governance
                    .record_audit(&session.user, "GRANT ROLE", &target, "OK");
                let _ = self
                    .catalog
                    .apply_governance(rustlakedb_catalog::GovernanceOp::RecordAudit(
                        security::make_persisted_audit(session, "GRANT ROLE", &target, "OK", "SQL"),
                    ))
                    .await;
                Ok(QueryExecutionResult {
                    command_tag: "GRANT ROLE".into(),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::RevokeRole {
                parent_role,
                child_role,
            } => {
                let target = format!("{parent_role} FROM {child_role}");
                self.governance
                    .require_security_admin(session, "REVOKE ROLE", &target)?;
                self.governance
                    .revoke_role_from_role(&parent_role, &child_role);
                let _ = self
                    .catalog
                    .apply_governance(rustlakedb_catalog::GovernanceOp::RevokeRoleFromRole {
                        parent_role,
                        child_role,
                    })
                    .await;
                self.governance
                    .record_audit(&session.user, "REVOKE ROLE", &target, "OK");
                Ok(QueryExecutionResult {
                    command_tag: "REVOKE ROLE".into(),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::GrantColumns {
                privilege,
                columns,
                table_name,
                role,
            } => {
                let target = format!("{}({}) ON {} TO {}", privilege, columns.join(","), table_name, role);
                self.governance
                    .require_security_admin(session, "GRANT COLUMNS", &target)?;
                self.governance
                    .grant_columns(&role, &table_name, columns.clone());
                let _ = self
                    .catalog
                    .apply_governance(rustlakedb_catalog::GovernanceOp::GrantColumns {
                        role,
                        table: table_name,
                        columns,
                    })
                    .await;
                self.governance
                    .record_audit(&session.user, "GRANT COLUMNS", &target, "OK");
                let _ = self
                    .catalog
                    .apply_governance(rustlakedb_catalog::GovernanceOp::RecordAudit(
                        security::make_persisted_audit(session, "GRANT COLUMNS", &target, "OK", "SQL"),
                    ))
                    .await;
                Ok(QueryExecutionResult {
                    command_tag: "GRANT".into(),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::CreateRlsPolicy {
                name,
                table_name,
                role,
                predicate,
            } => {
                let target = format!("{name} ON {table_name} FOR {role}");
                self.governance
                    .require_security_admin(session, "CREATE POLICY", &target)?;
                self.governance
                    .add_rls_policy(&role, &table_name, predicate.clone());
                let _ = self
                    .catalog
                    .apply_governance(rustlakedb_catalog::GovernanceOp::AddRlsPolicy {
                        role: role.clone(),
                        table: table_name.clone(),
                        predicate,
                    })
                    .await;
                self.governance
                    .record_audit(&session.user, "CREATE POLICY", &target, "OK");
                let _ = self
                    .catalog
                    .apply_governance(rustlakedb_catalog::GovernanceOp::RecordAudit(
                        security::make_persisted_audit(session, "CREATE POLICY", &target, "OK", "SQL"),
                    ))
                    .await;
                Ok(QueryExecutionResult {
                    command_tag: "CREATE POLICY".into(),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::CreateMaskingPolicy {
                name,
                table_name,
                target,
                role,
                mask_value,
            } => {
                let audit_target = format!("{name} ON {table_name}.{target} FOR {role}");
                self.governance
                    .require_security_admin(session, "CREATE MASKING POLICY", &audit_target)?;
                self.governance.add_masking_policy(
                    &role,
                    &table_name,
                    MaskingRule {
                        name: name.clone(),
                        target: target.clone(),
                        mask_value: mask_value.clone(),
                    },
                );
                let _ = self
                    .catalog
                    .apply_governance(rustlakedb_catalog::GovernanceOp::AddMaskingPolicy {
                        role: role.clone(),
                        table: table_name.clone(),
                        rule: rustlakedb_catalog::PersistedMaskingRule {
                            name: name.clone(),
                            target: target.clone(),
                            mask_value,
                        },
                    })
                    .await;
                self.governance.record_audit(
                    &session.user,
                    "CREATE MASKING POLICY",
                    &audit_target,
                    "OK",
                );
                let _ = self
                    .catalog
                    .apply_governance(rustlakedb_catalog::GovernanceOp::RecordAudit(
                        security::make_persisted_audit(
                            session,
                            "CREATE MASKING POLICY",
                            &audit_target,
                            "OK",
                            "SQL",
                        ),
                    ))
                    .await;
                Ok(QueryExecutionResult {
                    command_tag: "CREATE MASKING POLICY".into(),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::CreateTagMaskingPolicy {
                name,
                role,
                tag_key,
                tag_value,
                target,
                mask_value,
            } => {
                let audit_target = format!("{name} FOR {role} ON TAG {tag_key}={tag_value} MASK {target}");
                self.governance.require_security_admin(
                    session,
                    "CREATE TAG MASKING POLICY",
                    &audit_target,
                )?;
                let rule = rustlakedb_catalog::PersistedTagMaskingRule {
                    name,
                    role,
                    tag_key,
                    tag_value,
                    target,
                    mask_value,
                };
                self.governance.add_tag_masking_policy(rule.clone());
                let _ = self
                    .catalog
                    .apply_governance(rustlakedb_catalog::GovernanceOp::AddTagMaskingPolicy(rule))
                    .await;
                self.governance.record_audit(
                    &session.user,
                    "CREATE TAG MASKING POLICY",
                    &audit_target,
                    "OK",
                );
                Ok(QueryExecutionResult {
                    command_tag: "CREATE TAG MASKING POLICY".into(),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::CreateExternalCatalog {
                name,
                catalog_type,
                uri,
                token,
            } => {
                self.governance
                    .require_security_admin(session, "CREATE EXTERNAL CATALOG", &name)?;
                let cfg = rustlakedb_catalog::ExternalCatalogConfig {
                    name: name.clone(),
                    catalog_type: catalog_type.clone(),
                    uri: uri.clone(),
                    token,
                };
                self.governance.register_external_catalog(cfg.clone());
                let _ = self
                    .catalog
                    .apply_governance(rustlakedb_catalog::GovernanceOp::RegisterExternalCatalog(cfg))
                    .await;
                self.governance.record_audit(
                    &session.user,
                    "CREATE EXTERNAL CATALOG",
                    &format!("{name} ({catalog_type} @ {uri})"),
                    "OK",
                );
                Ok(QueryExecutionResult {
                    command_tag: "CREATE EXTERNAL CATALOG".into(),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::AttachExternalTable {
                local_table,
                catalog_name,
                remote_namespace,
                remote_table,
            } => {
                self.governance
                    .require_security_admin(session, "ATTACH EXTERNAL TABLE", &local_table)?;
                if let Ok(gov) = self.catalog.get_governance().await {
                    self.governance.hydrate_from_catalog(gov);
                }
                let ext = self
                    .governance
                    .get_external_catalog(&catalog_name)
                    .ok_or_else(|| {
                        RustLakeError::Catalog(format!(
                            "external catalog '{catalog_name}' not found"
                        ))
                    })?;
                let load_url = format!(
                    "{}/v1/namespaces/{}/tables/{}",
                    ext.uri.trim_end_matches('/'),
                    remote_namespace,
                    remote_table
                );
                let client = reqwest::Client::builder()
                    .timeout(std::time::Duration::from_secs(15))
                    .build()
                    .map_err(|e| RustLakeError::Execution(format!("federation client: {e}")))?;
                let mut req = client.get(&load_url);
                if let Some(ref tok) = ext.token {
                    req = req.bearer_auth(tok);
                }
                let resp = req.send().await.map_err(|e| {
                    RustLakeError::Execution(format!(
                        "federated catalog '{}' request failed ({load_url}): {e}",
                        ext.name
                    ))
                })?;
                if !resp.status().is_success() {
                    return Err(RustLakeError::Execution(format!(
                        "federated catalog '{}' returned HTTP {} for {remote_namespace}.{remote_table}",
                        ext.name,
                        resp.status()
                    )));
                }
                let doc: serde_json::Value = resp.json().await.map_err(|e| {
                    RustLakeError::Execution(format!("parse federated LoadTableResult: {e}"))
                })?;

                // Parse Iceberg REST OpenAPI v1/v3 `metadata.schemas[0].fields` -> FieldSchema
                let mut schema = Vec::new();
                if let Some(fields) = doc
                    .get("metadata")
                    .and_then(|m| m.get("schemas"))
                    .and_then(|s| s.as_array())
                    .and_then(|a| a.first())
                    .and_then(|s| s.get("fields"))
                    .and_then(|f| f.as_array())
                {
                    for f in fields {
                        let fid = f.get("id").and_then(|v| v.as_i64()).unwrap_or(1) as i32;
                        let fname = f
                            .get("name")
                            .and_then(|v| v.as_str())
                            .unwrap_or("col")
                            .to_string();
                        let required = f.get("required").and_then(|v| v.as_bool()).unwrap_or(false);
                        let dt = match f.get("type").and_then(|v| v.as_str()).unwrap_or("string") {
                            "long" | "int" => ColumnType::Int64,
                            "double" | "float" => ColumnType::Float64,
                            "boolean" => ColumnType::Bool,
                            "date" => ColumnType::Date,
                            "timestamp" | "timestamptz" => ColumnType::TimestampTz,
                            "variant" => ColumnType::Variant,
                            _ => ColumnType::Utf8,
                        };
                        schema.push(FieldSchema {
                            field_id: fid,
                            name: fname,
                            data_type: dt,
                            nullable: !required,
                        });
                    }
                }
                if schema.is_empty() {
                    return Err(RustLakeError::Execution(
                        "federated LoadTableResult contained no Iceberg schema fields".into(),
                    ));
                }

                let mut meta = IcebergTableMetadata::new(local_table.clone(), schema);
                meta.tags
                    .insert("federated_catalog".into(), ext.name.clone());
                meta.tags
                    .insert("federated_type".into(), ext.catalog_type.clone());
                meta.tags
                    .insert("federated_namespace".into(), remote_namespace.clone());
                meta.tags
                    .insert("federated_table".into(), remote_table.clone());
                if let Some(mloc) = doc.get("metadata-location").and_then(|v| v.as_str()) {
                    meta.tags
                        .insert("federated_metadata_location".into(), mloc.to_string());
                }
                let _ = self.catalog.drop_table(&local_table).await;
                self.catalog.create_table(meta).await?;

                // Attach active Iceberg data files from the remote catalog response if provided
                let mut attached_files = Vec::new();
                if let Some(files) = doc
                    .get("metadata")
                    .and_then(|m| m.get("snapshots"))
                    .and_then(|s| s.as_array())
                    .and_then(|a| a.last())
                    .and_then(|s| s.get("data-files"))
                    .and_then(|f| f.as_array())
                {
                    for f in files {
                        if let Some(fp) = f.get("file-path").and_then(|v| v.as_str()) {
                            attached_files.push(rustlakedb_catalog::DataFileEntry {
                                file_path: fp.to_string(),
                                row_group_id: 0,
                                row_count: f
                                    .get("record-count")
                                    .and_then(|v| v.as_u64())
                                    .unwrap_or(0),
                                byte_size: f
                                    .get("file-size-in-bytes")
                                    .and_then(|v| v.as_u64())
                                    .unwrap_or(0),
                                deletion_vector: Default::default(),
                                puffin_index: Default::default(),
                                ndv_estimates: HashMap::new(),
                                column_min: HashMap::new(),
                                column_max: HashMap::new(),
                                partition_values: HashMap::new(),
                                dv_path: None,
                                deleted_row_count: 0,
                            });
                        }
                    }
                }
                if !attached_files.is_empty() {
                    let cur_meta = self.catalog.get_table(&local_table).await?;
                    let snap_id = cur_meta.current_snapshot("main")?.snapshot_id;
                    let _ = self
                        .catalog
                        .commit_table(TableCommitProposal {
                            table_name: local_table.clone(),
                            branch: "main".into(),
                            expected_snapshot_id: snap_id,
                            added_files: attached_files,
                            removed_files: vec![],
                            is_append_only: true,
                        })
                        .await;
                }

                self.governance.record_audit(
                    &session.user,
                    "ATTACH EXTERNAL TABLE",
                    &format!("{local_table} FROM {catalog_name}.{remote_namespace}.{remote_table}"),
                    "OK",
                );
                Ok(QueryExecutionResult {
                    command_tag: format!("ATTACH EXTERNAL TABLE {local_table}"),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::AsofJoinQuery {
                left_table,
                left_alias,
                right_table,
                right_alias,
                entity_left_col,
                entity_right_col,
                ts_left_col,
                ts_right_col,
                is_left_outer,
                select_items,
                order_by_col,
                limit,
            } => {
                // Wave 42: Point-in-time leakage-free ML Feature Store ASOF JOIN!
                self.governance.check_access(session, &left_table, "SELECT")?;
                self.governance.check_access(session, &right_table, "SELECT")?;
                let left_meta = self.catalog.get_table(&left_table).await?;
                let right_meta = self.catalog.get_table(&right_table).await?;

                let mut left_rows = self.read_full_table_rows(&left_meta, branch).await?;
                let mut right_rows = self.read_full_table_rows(&right_meta, branch).await?;

                // Apply RLS if configured
                if let Some(pred) = self.governance.get_rls_policy(session, &left_table) {
                    left_rows.retain(|r| rustlakedb_worker::eval_filter(r, &pred));
                }
                if let Some(pred) = self.governance.get_rls_policy(session, &right_table) {
                    right_rows.retain(|r| rustlakedb_worker::eval_filter(r, &pred));
                }

                // Group right feature rows by entity key, sorted ascending by timestamp
                type AsofRowEntry = (f64, String, BTreeMap<String, ScalarValue>);
                let mut right_by_entity: HashMap<String, Vec<AsofRowEntry>> = HashMap::new();
                for rr in right_rows {
                    let ek = rr
                        .get(&entity_right_col)
                        .and_then(|v| v.to_pg_text())
                        .unwrap_or_default();
                    let (ts_num, ts_str) = scalar_asof_ts(rr.get(&ts_right_col));
                    right_by_entity
                        .entry(ek)
                        .or_default()
                        .push((ts_num, ts_str, rr));
                }
                for list in right_by_entity.values_mut() {
                    list.sort_by(|a, b| {
                        a.0.partial_cmp(&b.0)
                            .unwrap_or(std::cmp::Ordering::Equal)
                            .then_with(|| a.1.cmp(&b.1))
                    });
                }

                let mut joined_rows = Vec::new();
                for lr in left_rows {
                    let ek = lr
                        .get(&entity_left_col)
                        .and_then(|v| v.to_pg_text())
                        .unwrap_or_default();
                    let (lts_num, lts_str) = scalar_asof_ts(lr.get(&ts_left_col));
                    let matched_right = right_by_entity.get(&ek).and_then(|list| {
                        // Latest right row strictly <= left timestamp (zero future data leakage!)
                        list.iter()
                            .rev()
                            .find(|(rnum, rstr, _)| {
                                if lts_num.is_finite() && rnum.is_finite() {
                                    *rnum <= lts_num
                                } else {
                                    rstr <= &lts_str
                                }
                            })
                            .map(|(_, _, r)| r)
                    });
                    if matched_right.is_none() && !is_left_outer {
                        continue;
                    }
                    let mut out = BTreeMap::new();
                    for (src_expr, alias) in &select_items {
                        if src_expr == "*" {
                            for (k, v) in &lr {
                                out.insert(k.clone(), v.clone());
                            }
                            if let Some(rr) = matched_right {
                                for (k, v) in rr {
                                    out.entry(k.clone()).or_insert_with(|| v.clone());
                                }
                            }
                            continue;
                        }
                        let val = if let Some((pfx, col)) = src_expr.split_once('.') {
                            let c = col.trim_matches('"');
                            if pfx.eq_ignore_ascii_case(&left_alias)
                                || pfx.eq_ignore_ascii_case(&left_table)
                            {
                                lr.get(c).cloned().unwrap_or(ScalarValue::Null)
                            } else if pfx.eq_ignore_ascii_case(&right_alias)
                                || pfx.eq_ignore_ascii_case(&right_table)
                            {
                                matched_right
                                    .and_then(|r| r.get(c).cloned())
                                    .unwrap_or(ScalarValue::Null)
                            } else {
                                lr.get(c)
                                    .cloned()
                                    .or_else(|| matched_right.and_then(|r| r.get(c).cloned()))
                                    .unwrap_or(ScalarValue::Null)
                            }
                        } else {
                            let c = src_expr.trim_matches('"');
                            lr.get(c)
                                .cloned()
                                .or_else(|| matched_right.and_then(|r| r.get(c).cloned()))
                                .unwrap_or(ScalarValue::Null)
                        };
                        out.insert(alias.clone(), val);
                    }
                    joined_rows.push(out);
                }

                if let Some((ref ocol, desc)) = order_by_col {
                    joined_rows.sort_by(|a, b| {
                        let av = a.get(ocol);
                        let bv = b.get(ocol);
                        let ord = match (av.and_then(|v| v.as_f64()), bv.and_then(|v| v.as_f64())) {
                            (Some(af), Some(bf)) => {
                                af.partial_cmp(&bf).unwrap_or(std::cmp::Ordering::Equal)
                            }
                            _ => av
                                .and_then(|v| v.to_pg_text())
                                .cmp(&bv.and_then(|v| v.to_pg_text())),
                        };
                        if desc { ord.reverse() } else { ord }
                    });
                }
                if let Some(lim) = limit {
                    joined_rows.truncate(lim);
                }
                let cols: Vec<String> = if select_items.iter().any(|(s, _)| s == "*") {
                    joined_rows
                        .first()
                        .map(|r| r.keys().cloned().collect())
                        .unwrap_or_default()
                } else {
                    select_items.iter().map(|(_, a)| a.clone()).collect()
                };
                let mut batch = RowBatch::new(cols.clone(), joined_rows);
                let accessed = vec![left_table.clone(), right_table.clone()];
                self.governance.apply_masking(session, &accessed, &mut batch);
                let mut ttags = HashMap::new();
                if !left_meta.tags.is_empty() {
                    ttags.insert(left_table.clone(), left_meta.tags.clone());
                }
                if !right_meta.tags.is_empty() {
                    ttags.insert(right_table.clone(), right_meta.tags.clone());
                }
                self.governance.apply_tag_masking(session, &ttags, &mut batch);
                for tbl in &accessed {
                    let entry = self.governance.record_access(
                        "asof-join",
                        session,
                        tbl,
                        cols.clone(),
                        "SELECT",
                        "SQL",
                    );
                    let _ = self
                        .catalog
                        .apply_governance(rustlakedb_catalog::GovernanceOp::RecordAccess(entry))
                        .await;
                }
                let n = batch.num_rows();
                Ok(QueryExecutionResult {
                    command_tag: format!("SELECT {n}"),
                    dag: None,
                    batch,
                    stats: QueryExecutionStats {
                        stages_executed: 1,
                        tasks_executed: 1,
                        ..Default::default()
                    },
                })
            }
            PlannedCommand::RegisterModel {
                name,
                version,
                framework,
                artifact_uri,
                training_table,
                metrics,
                stage,
            } => {
                if stage.eq_ignore_ascii_case("production") {
                    self.governance.require_security_admin(
                        session,
                        "REGISTER PRODUCTION MODEL",
                        &format!("{name}:v{version}"),
                    )?;
                }
                let training_snapshot_id = match training_table.as_deref() {
                    Some(tbl) => self
                        .catalog
                        .get_table(tbl)
                        .await
                        .ok()
                        .and_then(|m| m.current_snapshot(branch).ok().map(|s| s.snapshot_id)),
                    None => None,
                };
                let model = rustlakedb_catalog::RegisteredModelVersion {
                    name: name.clone(),
                    version,
                    stage: stage.to_lowercase(),
                    artifact_uri,
                    framework,
                    training_table: training_table.clone(),
                    training_snapshot_id,
                    metrics,
                    created_by: session.user.clone(),
                    created_ms: security::epoch_ms(),
                };
                self.governance.register_model(model.clone());
                let _ = self
                    .catalog
                    .apply_governance(rustlakedb_catalog::GovernanceOp::RegisterModel(model))
                    .await;
                if let Some(ref src_tbl) = training_table {
                    let tgt = format!("model:{name}:v{version}");
                    self.governance
                        .record_lineage(src_tbl, &tgt, "MODEL_TRAINING", &session.user);
                    let _ = self
                        .catalog
                        .apply_governance(rustlakedb_catalog::GovernanceOp::RecordLineage(
                            rustlakedb_catalog::PersistedLineageEdge {
                                source_table: src_tbl.clone(),
                                target_table: tgt,
                                operation: "MODEL_TRAINING".into(),
                                user: session.user.clone(),
                                timestamp_ms: security::epoch_ms(),
                            },
                        ))
                        .await;
                }
                self.governance.record_audit(
                    &session.user,
                    "REGISTER MODEL",
                    &format!("{name}:v{version}"),
                    "OK",
                );
                let _ = self
                    .catalog
                    .apply_governance(rustlakedb_catalog::GovernanceOp::RecordAudit(
                        security::make_persisted_audit(
                            session,
                            "REGISTER MODEL",
                            &format!("{name}:v{version}"),
                            "OK",
                            "SQL",
                        ),
                    ))
                    .await;
                Ok(QueryExecutionResult {
                    command_tag: format!("REGISTER MODEL {name}:v{version}"),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::AlterModelStage {
                name,
                version,
                stage,
            } => {
                if stage.eq_ignore_ascii_case("production") {
                    self.governance.require_security_admin(
                        session,
                        "PROMOTE MODEL",
                        &format!("{name}:v{version}"),
                    )?;
                }
                if let Ok(gov) = self.catalog.get_governance().await {
                    self.governance.hydrate_from_catalog(gov);
                }
                if !self.governance.set_model_stage(&name, version, &stage) {
                    return Err(RustLakeError::Catalog(format!(
                        "model '{name}' version {version} not found"
                    )));
                }
                let _ = self
                    .catalog
                    .apply_governance(rustlakedb_catalog::GovernanceOp::SetModelStage {
                        name: name.clone(),
                        version,
                        stage: stage.clone(),
                    })
                    .await;
                self.governance.record_audit(
                    &session.user,
                    "ALTER MODEL STAGE",
                    &format!("{name}:v{version} -> {stage}"),
                    "OK",
                );
                Ok(QueryExecutionResult {
                    command_tag: format!("ALTER MODEL {name}:v{version} STAGE={stage}"),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::ShowModels => {
                if let Ok(gov) = self.catalog.get_governance().await {
                    self.governance.hydrate_from_catalog(gov);
                }
                let models = self.governance.list_models();
                let cols = vec![
                    "model_name".into(),
                    "version".into(),
                    "stage".into(),
                    "framework".into(),
                    "artifact_uri".into(),
                    "training_table".into(),
                    "training_snapshot_id".into(),
                    "metrics".into(),
                    "created_by".into(),
                ];
                let rows: Vec<BTreeMap<String, ScalarValue>> = models
                    .into_iter()
                    .map(|m| {
                        BTreeMap::from([
                            ("model_name".into(), ScalarValue::Utf8(m.name)),
                            ("version".into(), ScalarValue::Int64(m.version as i64)),
                            ("stage".into(), ScalarValue::Utf8(m.stage)),
                            ("framework".into(), ScalarValue::Utf8(m.framework)),
                            ("artifact_uri".into(), ScalarValue::Utf8(m.artifact_uri)),
                            (
                                "training_table".into(),
                                m.training_table
                                    .map(ScalarValue::Utf8)
                                    .unwrap_or(ScalarValue::Null),
                            ),
                            (
                                "training_snapshot_id".into(),
                                m.training_snapshot_id
                                    .map(|s| ScalarValue::Int64(s as i64))
                                    .unwrap_or(ScalarValue::Null),
                            ),
                            (
                                "metrics".into(),
                                ScalarValue::Json(serde_json::to_value(&m.metrics).unwrap_or(serde_json::Value::Null)),
                            ),
                            ("created_by".into(), ScalarValue::Utf8(m.created_by)),
                        ])
                    })
                    .collect();
                let n = rows.len();
                Ok(QueryExecutionResult {
                    command_tag: format!("SELECT {n}"),
                    dag: None,
                    batch: RowBatch::new(cols, rows),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::CreateFeatureView {
                name,
                entity_key,
                timestamp_col,
                source_table,
                query_sql,
            } => {
                let fv = rustlakedb_catalog::FeatureViewDef {
                    name: name.clone(),
                    entity_key,
                    timestamp_col,
                    source_table: source_table.clone(),
                    query_sql: query_sql.clone(),
                    created_by: session.user.clone(),
                    created_ms: security::epoch_ms(),
                };
                self.governance.register_feature_view(fv.clone());
                let _ = self
                    .catalog
                    .apply_governance(rustlakedb_catalog::GovernanceOp::RegisterFeatureView(fv))
                    .await;
                self.governance.record_lineage(
                    &source_table,
                    &format!("feature_view:{name}"),
                    "FEATURE_VIEW",
                    &session.user,
                );
                self.governance.record_audit(
                    &session.user,
                    "CREATE FEATURE VIEW",
                    &name,
                    "OK",
                );
                Ok(QueryExecutionResult {
                    command_tag: format!("CREATE FEATURE VIEW {name}"),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::ShowFeatureViews => {
                if let Ok(gov) = self.catalog.get_governance().await {
                    self.governance.hydrate_from_catalog(gov);
                }
                let fvs = self.governance.list_feature_views();
                let cols = vec![
                    "feature_view".into(),
                    "entity_key".into(),
                    "timestamp_col".into(),
                    "source_table".into(),
                    "query_sql".into(),
                    "created_by".into(),
                ];
                let rows: Vec<BTreeMap<String, ScalarValue>> = fvs
                    .into_iter()
                    .map(|f| {
                        BTreeMap::from([
                            ("feature_view".into(), ScalarValue::Utf8(f.name)),
                            ("entity_key".into(), ScalarValue::Utf8(f.entity_key)),
                            ("timestamp_col".into(), ScalarValue::Utf8(f.timestamp_col)),
                            ("source_table".into(), ScalarValue::Utf8(f.source_table)),
                            ("query_sql".into(), ScalarValue::Utf8(f.query_sql)),
                            ("created_by".into(), ScalarValue::Utf8(f.created_by)),
                        ])
                    })
                    .collect();
                let n = rows.len();
                Ok(QueryExecutionResult {
                    command_tag: format!("SELECT {n}"),
                    dag: None,
                    batch: RowBatch::new(cols, rows),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::CreateUser {
                username,
                password,
                role,
                account_type,
            } => {
                self.governance
                    .require_security_admin(session, "CREATE USER", &username)?;
                let (salt_b64, iterations, stored_key_b64, server_key_b64) =
                    crate::security::GovernanceState::derive_scram_verifier(&password);
                let acct = rustlakedb_catalog::PersistedUserAccount {
                    username: username.clone(),
                    role: role.clone(),
                    account_type: account_type.clone(),
                    enabled: true,
                    salt_b64,
                    iterations,
                    stored_key_b64,
                    server_key_b64,
                    created_by: session.user.clone(),
                    created_ms: security::epoch_ms(),
                };
                self.governance.upsert_user(acct.clone());
                let _ = self
                    .catalog
                    .apply_governance(rustlakedb_catalog::GovernanceOp::CreateRole(role.clone()))
                    .await;
                let _ = self
                    .catalog
                    .apply_governance(rustlakedb_catalog::GovernanceOp::CreateRole(
                        username.clone(),
                    ))
                    .await;
                if !username.eq_ignore_ascii_case(&role) {
                    let _ = self
                        .catalog
                        .apply_governance(rustlakedb_catalog::GovernanceOp::GrantRoleToRole {
                            parent_role: role.clone(),
                            child_role: username.clone(),
                        })
                        .await;
                }
                let _ = self
                    .catalog
                    .apply_governance(rustlakedb_catalog::GovernanceOp::UpsertUser(acct))
                    .await;
                let target = format!("{username} (type={account_type}, role={role})");
                self.governance
                    .record_audit(&session.user, "CREATE USER", &target, "OK");
                let _ = self
                    .catalog
                    .apply_governance(rustlakedb_catalog::GovernanceOp::RecordAudit(
                        security::make_persisted_audit(session, "CREATE USER", &target, "OK", "SQL"),
                    ))
                    .await;
                Ok(QueryExecutionResult {
                    command_tag: format!("CREATE USER {username}"),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::AlterUser {
                username,
                password,
                role,
                enabled,
            } => {
                self.governance
                    .require_security_admin(session, "ALTER USER", &username)?;
                if let Ok(gov) = self.catalog.get_governance().await {
                    self.governance.hydrate_from_catalog(gov);
                }
                let mut acct = self.governance.get_user(&username).ok_or_else(|| {
                    RustLakeError::Catalog(format!("user '{username}' does not exist"))
                })?;
                if let Some(pw) = password {
                    let (salt_b64, iterations, stored_key_b64, server_key_b64) =
                        crate::security::GovernanceState::derive_scram_verifier(&pw);
                    acct.salt_b64 = salt_b64;
                    acct.iterations = iterations;
                    acct.stored_key_b64 = stored_key_b64;
                    acct.server_key_b64 = server_key_b64;
                }
                if let Some(new_role) = role {
                    acct.role = new_role.clone();
                    let _ = self
                        .catalog
                        .apply_governance(rustlakedb_catalog::GovernanceOp::CreateRole(
                            new_role.clone(),
                        ))
                        .await;
                    if !username.eq_ignore_ascii_case(&new_role) {
                        let _ = self
                            .catalog
                            .apply_governance(rustlakedb_catalog::GovernanceOp::GrantRoleToRole {
                                parent_role: new_role,
                                child_role: username.clone(),
                            })
                            .await;
                    }
                }
                if let Some(en) = enabled {
                    acct.enabled = en;
                }
                self.governance.upsert_user(acct.clone());
                let _ = self
                    .catalog
                    .apply_governance(rustlakedb_catalog::GovernanceOp::UpsertUser(acct))
                    .await;
                self.governance
                    .record_audit(&session.user, "ALTER USER", &username, "OK");
                let _ = self
                    .catalog
                    .apply_governance(rustlakedb_catalog::GovernanceOp::RecordAudit(
                        security::make_persisted_audit(session, "ALTER USER", &username, "OK", "SQL"),
                    ))
                    .await;
                Ok(QueryExecutionResult {
                    command_tag: format!("ALTER USER {username}"),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::DropUser {
                username,
                if_exists,
            } => {
                self.governance
                    .require_security_admin(session, "DROP USER", &username)?;
                if let Ok(gov) = self.catalog.get_governance().await {
                    self.governance.hydrate_from_catalog(gov);
                }
                if !self.governance.drop_user(&username) && !if_exists {
                    return Err(RustLakeError::Catalog(format!(
                        "user '{username}' does not exist"
                    )));
                }
                let _ = self
                    .catalog
                    .apply_governance(rustlakedb_catalog::GovernanceOp::DropUser(
                        username.clone(),
                    ))
                    .await;
                self.governance
                    .record_audit(&session.user, "DROP USER", &username, "OK");
                let _ = self
                    .catalog
                    .apply_governance(rustlakedb_catalog::GovernanceOp::RecordAudit(
                        security::make_persisted_audit(session, "DROP USER", &username, "OK", "SQL"),
                    ))
                    .await;
                Ok(QueryExecutionResult {
                    command_tag: format!("DROP USER {username}"),
                    dag: None,
                    batch: RowBatch::default(),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::ShowUsers => {
                if let Ok(gov) = self.catalog.get_governance().await {
                    self.governance.hydrate_from_catalog(gov);
                }
                let users = self.governance.list_users_redacted();
                let cols = vec![
                    "username".into(),
                    "account_type".into(),
                    "role".into(),
                    "enabled".into(),
                    "created_by".into(),
                ];
                let rows: Vec<BTreeMap<String, ScalarValue>> = users
                    .into_iter()
                    .map(|u| {
                        BTreeMap::from([
                            (
                                "username".into(),
                                ScalarValue::Utf8(
                                    u["username"].as_str().unwrap_or("").to_string(),
                                ),
                            ),
                            (
                                "account_type".into(),
                                ScalarValue::Utf8(
                                    u["account_type"].as_str().unwrap_or("DATABASE").to_string(),
                                ),
                            ),
                            (
                                "role".into(),
                                ScalarValue::Utf8(u["role"].as_str().unwrap_or("").to_string()),
                            ),
                            (
                                "enabled".into(),
                                ScalarValue::Bool(u["enabled"].as_bool().unwrap_or(true)),
                            ),
                            (
                                "created_by".into(),
                                ScalarValue::Utf8(
                                    u["created_by"].as_str().unwrap_or("").to_string(),
                                ),
                            ),
                        ])
                    })
                    .collect();
                let n = rows.len();
                Ok(QueryExecutionResult {
                    command_tag: format!("SELECT {n}"),
                    dag: None,
                    batch: RowBatch::new(cols, rows),
                    stats: QueryExecutionStats::default(),
                })
            }
            PlannedCommand::ShowQueries => {
                let active = self.governance.active_queries_snapshot();
                let cols = vec![
                    "query_id".into(),
                    "user_name".into(),
                    "sql".into(),
                    "started_ms".into(),
                ];
                let rows = active
                    .into_iter()
                    .map(|q| {
                        BTreeMap::from([
                            ("query_id".into(), ScalarValue::Utf8(q.query_id)),
                            ("user_name".into(), ScalarValue::Utf8(q.user)),
                            ("sql".into(), ScalarValue::Utf8(q.sql)),
                            ("started_ms".into(), ScalarValue::Int64(q.started_ms as i64)),
                        ])
                    })
                    .collect();
                Ok(QueryExecutionResult {
                    command_tag: "SHOW QUERIES".into(),
                    dag: None,
                    batch: RowBatch::new(cols, rows),
                    stats: QueryExecutionStats::default(),
                })
            }
        }
    }

    async fn expand_virtual_views(&self, sql: &str) -> String {
        let trimmed = sql.trim();
        let upper = trimmed.to_uppercase();
        if !upper.starts_with("SELECT ") && !upper.starts_with("EXPLAIN ") {
            return sql.to_string();
        }
        let Ok(views) = self.catalog.list_views().await else {
            return sql.to_string();
        };
        let virtual_views: Vec<ViewDefinition> = views
            .into_iter()
            .filter(|v| !v.materialized && trimmed.contains(&v.name))
            .collect();
        if virtual_views.is_empty() {
            return sql.to_string();
        }
        let ctes: Vec<String> = virtual_views
            .into_iter()
            .map(|v| format!("{} AS ({})", v.name, v.query_sql))
            .collect();
        rewrite_virtual_views_sql(trimmed, &ctes)
    }

    /// Wave 6 + Wave 9 Subquery Pre-Evaluator: rewrites `IN (SELECT ...)`, `NOT IN (SELECT ...)`,
    /// `EXISTS (SELECT ...)`, and `NOT EXISTS (SELECT ...)` across distributed scans!
    async fn rewrite_subqueries(
        &self,
        sql: &str,
        branch: &str,
        session: &SessionContext,
    ) -> Result<String> {
        let mut current = sql.to_string();

        // 1a. Handle `NOT EXISTS (SELECT ...)` first (including correlated `WHERE inner.k = outer.k`)
        loop {
            let upper = current.to_uppercase();
            let Some(ex_pos) = upper.find("NOT EXISTS (SELECT ") else {
                break;
            };
            let open_paren = ex_pos + "NOT EXISTS ".len();
            let Some(close_paren) = find_matching_paren(&current, open_paren) else {
                break;
            };
            let sub_sql = current[open_paren + 1..close_paren].trim().to_string();
            let replacement = if let Some((outer_col, inner_in_sql)) =
                try_decorrelate_exists(&current[..ex_pos], &sub_sql)
            {
                format!("{outer_col} NOT IN ({inner_in_sql})")
            } else {
                let sub_res = Box::pin(self.execute_sql_inner(&sub_sql, branch, session)).await?;
                if sub_res.batch.num_rows() == 0 {
                    "1 = 1".to_string()
                } else {
                    "1 = 0".to_string()
                }
            };
            current = format!(
                "{}{}{}",
                &current[..ex_pos],
                replacement,
                &current[close_paren + 1..]
            );
        }

        // 1b. Handle `EXISTS (SELECT ...)` (including correlated `WHERE inner.k = outer.k`)
        loop {
            let upper = current.to_uppercase();
            let Some(ex_pos) = upper.find("EXISTS (SELECT ") else {
                break;
            };
            let open_paren = ex_pos + "EXISTS ".len();
            let Some(close_paren) = find_matching_paren(&current, open_paren) else {
                break;
            };
            let sub_sql = current[open_paren + 1..close_paren].trim().to_string();
            let replacement = if let Some((outer_col, inner_in_sql)) =
                try_decorrelate_exists(&current[..ex_pos], &sub_sql)
            {
                format!("{outer_col} IN ({inner_in_sql})")
            } else {
                let sub_res = Box::pin(self.execute_sql_inner(&sub_sql, branch, session)).await?;
                if sub_res.batch.num_rows() > 0 {
                    "1 = 1".to_string()
                } else {
                    "1 = 0".to_string()
                }
            };
            current = format!(
                "{}{}{}",
                &current[..ex_pos],
                replacement,
                &current[close_paren + 1..]
            );
        }

        // 2a. Handle `NOT IN (SELECT ...)`
        loop {
            let upper = current.to_uppercase();
            let Some(in_pos) = upper.find(" NOT IN (SELECT ") else {
                break;
            };
            let open_paren = in_pos + " NOT IN ".len();
            let Some(close_paren) = find_matching_paren(&current, open_paren) else {
                break;
            };
            let sub_sql = current[open_paren + 1..close_paren].trim().to_string();
            let sub_res = Box::pin(self.execute_sql_inner(&sub_sql, branch, session)).await?;
            let first_col = sub_res.batch.columns.first().cloned().unwrap_or_default();
            let mut lits = Vec::new();
            for row in &sub_res.batch.rows {
                if let Some(v) = row.get(&first_col) {
                    match v {
                        ScalarValue::Int64(i) => lits.push(i.to_string()),
                        ScalarValue::Float64(f) => lits.push(f.to_string()),
                        ScalarValue::Bool(b) => lits.push(b.to_string()),
                        ScalarValue::Utf8(s) => lits.push(format!("'{}'", s.replace('\'', "''"))),
                        _ => {}
                    }
                }
            }
            let replacement = if lits.is_empty() {
                " NOT IN ('__rustlakedb_empty_subquery__')".to_string()
            } else {
                format!(" NOT IN ({})", lits.join(", "))
            };
            current = format!(
                "{}{}{}",
                &current[..in_pos],
                replacement,
                &current[close_paren + 1..]
            );
        }

        // 2b. Handle `IN (SELECT ...)`
        loop {
            let upper = current.to_uppercase();
            let Some(in_pos) = upper.find(" IN (SELECT ") else {
                break;
            };
            let open_paren = in_pos + " IN ".len();
            let Some(close_paren) = find_matching_paren(&current, open_paren) else {
                break;
            };
            let sub_sql = current[open_paren + 1..close_paren].trim().to_string();
            let sub_res = Box::pin(self.execute_sql_inner(&sub_sql, branch, session)).await?;
            let first_col = sub_res.batch.columns.first().cloned().unwrap_or_default();
            let mut lits = Vec::new();
            for row in &sub_res.batch.rows {
                if let Some(v) = row.get(&first_col) {
                    match v {
                        ScalarValue::Int64(i) => lits.push(i.to_string()),
                        ScalarValue::Float64(f) => lits.push(f.to_string()),
                        ScalarValue::Bool(b) => lits.push(b.to_string()),
                        ScalarValue::Utf8(s) => lits.push(format!("'{}'", s.replace('\'', "''"))),
                        _ => {}
                    }
                }
            }
            let replacement = if lits.is_empty() {
                " IN ('__rustlakedb_empty_subquery__')".to_string()
            } else {
                format!(" IN ({})", lits.join(", "))
            };
            current = format!(
                "{}{}{}",
                &current[..in_pos],
                replacement,
                &current[close_paren + 1..]
            );
        }

        // 3. Handle scalar subqueries in WHERE/HAVING comparisons (`< (SELECT ...)`, `> (SELECT ...)`, `= (SELECT ...)`, etc., Wave 19 TPC-H)
        loop {
            let upper = current.to_uppercase();
            let found = ["<= (SELECT ", ">= (SELECT ", "<> (SELECT ", "!= (SELECT ", "= (SELECT ", "< (SELECT ", "> (SELECT "]
                .iter()
                .filter_map(|pat| upper.find(pat).map(|pos| (pos, *pat)))
                .min_by_key(|(pos, _)| *pos);
            let Some((op_pos, pat)) = found else {
                break;
            };
            let op_str = pat.trim_end_matches("(SELECT ").trim();
            let open_paren = op_pos + pat.len() - "(SELECT ".len();
            let Some(close_paren) = find_matching_paren(&current, open_paren) else {
                break;
            };
            let sub_sql = current[open_paren + 1..close_paren].trim().to_string();
            let sub_res = Box::pin(self.execute_sql_inner(&sub_sql, branch, session)).await?;
            let first_col = sub_res.batch.columns.first().cloned().unwrap_or_default();
            let scalar_lit = sub_res
                .batch
                .rows
                .first()
                .and_then(|r| r.get(&first_col))
                .map(|v| match v {
                    ScalarValue::Int64(i) => i.to_string(),
                    ScalarValue::Float64(f) => f.to_string(),
                    ScalarValue::Decimal(d, s) => {
                        rustlakedb_protocol::format_decimal_i128(*d, *s)
                    }
                    ScalarValue::Bool(b) => b.to_string(),
                    ScalarValue::Utf8(s) => format!("'{}'", s.replace('\'', "''")),
                    ScalarValue::Date(d) => {
                        format!("'{}'", rustlakedb_protocol::format_iso_date_days(*d))
                    }
                    _ => "NULL".to_string(),
                })
                .unwrap_or_else(|| "NULL".to_string());
            current = format!(
                "{}{} {}{}",
                &current[..op_pos],
                op_str,
                scalar_lit,
                &current[close_paren + 1..]
            );
        }

        Ok(current)
    }

    async fn materialize_view_table(
        &self,
        name: &str,
        query_sql: &str,
        branch: &str,
        session: &SessionContext,
    ) -> Result<usize> {
        let res = Box::pin(self.execute_sql_inner(query_sql, branch, session)).await?;
        let batch = res.batch;
        let schema: Vec<FieldSchema> = batch
            .columns
            .iter()
            .enumerate()
            .map(|(idx, col)| {
                let dt = batch
                    .rows
                    .iter()
                    .filter_map(|r| r.get(col))
                    .find(|v| !matches!(v, ScalarValue::Null))
                    .map(|v| match v {
                        ScalarValue::Int64(_) => ColumnType::Int64,
                        ScalarValue::Float64(_) => ColumnType::Float64,
                        ScalarValue::Bool(_) => ColumnType::Bool,
                        ScalarValue::Json(_) => ColumnType::Variant,
                        _ => ColumnType::Utf8,
                    })
                    .unwrap_or(ColumnType::Utf8);
                FieldSchema {
                    field_id: (idx + 1) as i32,
                    name: col.clone(),
                    data_type: dt,
                    nullable: true,
                }
            })
            .collect();

        let existing = self.catalog.get_table(name).await.ok();
        let (expected_snap, old_files) = match existing {
            Some(meta) => {
                let s = meta.current_snapshot(branch)?;
                (
                    s.snapshot_id,
                    s.data_files.iter().map(|f| f.file_path.clone()).collect(),
                )
            }
            None => {
                self.catalog
                    .create_table(IcebergTableMetadata::new(name, schema.clone()))
                    .await?;
                (1, vec![])
            }
        };

        let row_count = batch.num_rows();
        let added_files = if row_count > 0 {
            let path = format!("{name}/data/mv-{}.parquet", Uuid::new_v4());
            vec![self.store.write_data_file(&path, &schema, &batch).await?]
        } else {
            vec![]
        };

        self.catalog
            .commit_table(TableCommitProposal {
                table_name: name.to_string(),
                branch: branch.to_string(),
                expected_snapshot_id: expected_snap,
                added_files,
                removed_files: old_files,
                is_append_only: false,
            })
            .await?;
        let updated = self.catalog.get_table(name).await?;
        self.store.write_iceberg_metadata(&updated, branch).await?;
        Ok(row_count)
    }

    /// Streaming / Bulk NDJSON ingestion with optional Dead-Letter Queue (`<table_name>_dlq`) routing (Wave 2).
    pub async fn ingest_ndjson(
        &self,
        table_name: &str,
        branch: &str,
        body: &str,
        on_error_continue: bool,
    ) -> Result<(usize, usize)> {
        let meta = self.catalog.get_table(table_name).await?;
        let snap = meta.current_snapshot(branch)?;
        let cols: Vec<String> = meta.schema.iter().map(|f| f.name.clone()).collect();
        let mut good_rows = Vec::new();
        let mut bad_lines: Vec<(String, String)> = Vec::new();

        for line in body.lines() {
            let l = line.trim();
            if l.is_empty() {
                continue;
            }
            match serde_json::from_str::<serde_json::Value>(l) {
                Ok(serde_json::Value::Object(obj)) => {
                    let mut row = BTreeMap::new();
                    let mut row_err: Option<String> = None;
                    for col in &meta.schema {
                        match obj.get(&col.name) {
                            None | Some(serde_json::Value::Null) => {
                                row.insert(col.name.clone(), ScalarValue::Null);
                            }
                            Some(val) => match coerce_json_value(val, &col.data_type) {
                                Ok(sv) => {
                                    row.insert(col.name.clone(), sv);
                                }
                                Err(e) => {
                                    row_err = Some(e);
                                    break;
                                }
                            },
                        }
                    }
                    if let Some(err_msg) = row_err {
                        if on_error_continue {
                            bad_lines.push((l.to_string(), err_msg));
                        } else {
                            return Err(RustLakeError::Execution(format!(
                                "NDJSON ingest schema error: {err_msg}"
                            )));
                        }
                    } else {
                        good_rows.push(row);
                    }
                }
                Ok(_) => {
                    let msg = "expected JSON object per NDJSON line".to_string();
                    if on_error_continue {
                        bad_lines.push((l.to_string(), msg));
                    } else {
                        return Err(RustLakeError::Execution(msg));
                    }
                }
                Err(e) => {
                    if on_error_continue {
                        bad_lines.push((l.to_string(), e.to_string()));
                    } else {
                        return Err(RustLakeError::Execution(format!("invalid NDJSON line: {e}")));
                    }
                }
            }
        }

        let loaded = good_rows.len();
        if loaded > 0 {
            let batch = RowBatch::new(cols, good_rows);
            let path = format!("{table_name}/data/ingest-{}.parquet", Uuid::new_v4());
            let entry = self
                .store
                .write_data_file(&path, &meta.schema, &batch)
                .await?;
            self.catalog
                .commit_table(TableCommitProposal {
                    table_name: table_name.to_string(),
                    branch: branch.to_string(),
                    expected_snapshot_id: snap.snapshot_id,
                    added_files: vec![entry],
                    removed_files: vec![],
                    is_append_only: true,
                })
                .await?;
            let updated = self.catalog.get_table(table_name).await?;
            self.store.write_iceberg_metadata(&updated, branch).await?;
        }

        let dlq_count = bad_lines.len();
        if dlq_count > 0 {
            let dlq_table = format!("{table_name}_dlq");
            let dlq_schema = vec![
                FieldSchema {
                    field_id: 1,
                    name: "raw_line".into(),
                    data_type: ColumnType::Utf8,
                    nullable: false,
                },
                FieldSchema {
                    field_id: 2,
                    name: "error".into(),
                    data_type: ColumnType::Utf8,
                    nullable: false,
                },
            ];
            if self.catalog.get_table(&dlq_table).await.is_err() {
                self.catalog
                    .create_table(IcebergTableMetadata::new(&dlq_table, dlq_schema.clone()))
                    .await?;
            }
            let dlq_meta = self.catalog.get_table(&dlq_table).await?;
            let dlq_snap = dlq_meta.current_snapshot("main")?;
            let dlq_rows: Vec<BTreeMap<String, ScalarValue>> = bad_lines
                .into_iter()
                .map(|(raw, err)| {
                    BTreeMap::from([
                        ("raw_line".into(), ScalarValue::Utf8(raw)),
                        ("error".into(), ScalarValue::Utf8(err)),
                    ])
                })
                .collect();
            let dlq_batch = RowBatch::new(vec!["raw_line".into(), "error".into()], dlq_rows);
            let dlq_path = format!("{dlq_table}/data/dlq-{}.parquet", Uuid::new_v4());
            let dlq_entry = self
                .store
                .write_data_file(&dlq_path, &dlq_schema, &dlq_batch)
                .await?;
            self.catalog
                .commit_table(TableCommitProposal {
                    table_name: dlq_table,
                    branch: "main".into(),
                    expected_snapshot_id: dlq_snap.snapshot_id,
                    added_files: vec![dlq_entry],
                    removed_files: vec![],
                    is_append_only: true,
                })
                .await?;
        }

        Ok((loaded, dlq_count))
    }

    /// Wave 13 Debezium-Compatible Streaming CDC Ingestion with Exactly-Once Offset Watermarks:
    /// Processes `{"op": "c"|"u"|"d", "offset": N, "key_col": "id", "before": {...}, "after": {...}}`
    /// envelopes, skips duplicate offsets (`offset <= watermark`), applies deletes/updates atomically
    /// via Iceberg v3 Deletion Vectors, and commits new row versions in a single OCC transaction!
    pub async fn ingest_cdc_events(
        &self,
        table_name: &str,
        branch: &str,
        stream_id: &str,
        events: &[serde_json::Value],
    ) -> Result<serde_json::Value> {
        let meta = self.catalog.get_table(table_name).await?;
        let snap = meta.current_snapshot(branch)?;
        let watermark = self.governance.get_cdc_offset(table_name, stream_id);
        let default_key = meta
            .schema
            .first()
            .map(|f| f.name.clone())
            .unwrap_or_else(|| "id".into());

        let mut max_offset = watermark;
        let mut skipped_duplicates = 0usize;
        let mut applied = 0usize;
        let mut deletes = 0usize;
        let mut upserts = 0usize;
        let mut keys_to_delete: HashMap<String, std::collections::HashSet<String>> = HashMap::new();
        let mut latest_upserts: BTreeMap<String, BTreeMap<String, ScalarValue>> = BTreeMap::new();
        let mut key_order_fallback: Vec<BTreeMap<String, ScalarValue>> = Vec::new();

        for ev in events {
            let offset = ev.get("offset").and_then(|v| v.as_u64()).unwrap_or(0);
            if offset > 0 && offset <= watermark {
                skipped_duplicates += 1;
                continue;
            }
            if offset > max_offset {
                max_offset = offset;
            }
            let op = ev.get("op").and_then(|v| v.as_str()).unwrap_or("c");
            let key_col = ev
                .get("key_col")
                .and_then(|v| v.as_str())
                .unwrap_or(&default_key)
                .to_string();

            let parse_obj = |obj: &serde_json::Map<String, serde_json::Value>| {
                let mut row = BTreeMap::new();
                for col in &meta.schema {
                    match obj.get(&col.name) {
                        None | Some(serde_json::Value::Null) => {
                            row.insert(col.name.clone(), ScalarValue::Null);
                        }
                        Some(v) => {
                            let sv = coerce_json_value(v, &col.data_type)
                                .unwrap_or(ScalarValue::Null);
                            row.insert(col.name.clone(), sv);
                        }
                    }
                }
                row
            };

            match op {
                "d" | "D" => {
                    let src = ev
                        .get("before")
                        .or_else(|| ev.get("after"))
                        .and_then(|v| v.as_object());
                    if let Some(obj) = src {
                        let row = parse_obj(obj);
                        if let Some(k) = row.get(&key_col).and_then(|v| v.to_pg_text()) {
                            keys_to_delete.entry(key_col).or_default().insert(k.clone());
                            latest_upserts.remove(&k);
                            deletes += 1;
                            applied += 1;
                        }
                    }
                }
                "u" | "U" => {
                    if let Some(obj) = ev.get("after").and_then(|v| v.as_object()) {
                        let row = parse_obj(obj);
                        if let Some(k) = row.get(&key_col).and_then(|v| v.to_pg_text()) {
                            keys_to_delete.entry(key_col).or_default().insert(k.clone());
                            latest_upserts.insert(k, row);
                            upserts += 1;
                            applied += 1;
                        }
                    }
                }
                _ => {
                    if let Some(obj) = ev.get("after").and_then(|v| v.as_object()) {
                        let row = parse_obj(obj);
                        if let Some(k) = row.get(&key_col).and_then(|v| v.to_pg_text()) {
                            latest_upserts.insert(k, row);
                        } else {
                            key_order_fallback.push(row);
                        }
                        upserts += 1;
                        applied += 1;
                    }
                }
            }
        }

        // Apply immutable Iceberg v3 Deletion Vectors for updated/deleted keys in existing Parquet files
        let mut removed_files = Vec::new();
        let mut added_files = Vec::new();
        if !keys_to_delete.is_empty() {
            for df in &snap.data_files {
                let mut dv = self
                    .store
                    .read_deletion_vector_at(df.dv_path.as_deref())
                    .await?;
                let file_batch = self
                    .store
                    .read_data_file_with_dv(
                        &df.file_path,
                        df.dv_path.as_deref(),
                        &meta.schema,
                        None,
                    )
                    .await?;
                let mut phys_idx: u32 = 0;
                let mut changed = false;
                for row in &file_batch.rows {
                    while dv.contains(phys_idx) {
                        phys_idx += 1;
                    }
                    let should_del = keys_to_delete.iter().any(|(kcol, kset)| {
                        row.get(kcol)
                            .and_then(|v| v.to_pg_text())
                            .is_some_and(|kv| kset.contains(&kv))
                    });
                    if should_del {
                        dv.insert(phys_idx);
                        changed = true;
                    }
                    phys_idx += 1;
                }
                if changed {
                    let new_dv_path = format!("{}.dv.{}.roaring", df.file_path, Uuid::new_v4());
                    self.store
                        .write_deletion_vector_at(&new_dv_path, &dv)
                        .await?;
                    removed_files.push(df.file_path.clone());
                    let mut updated_df = df.clone();
                    updated_df.dv_path = Some(new_dv_path);
                    updated_df.deleted_row_count = dv.len();
                    added_files.push(updated_df);
                }
            }
        }

        let mut rows_to_write: Vec<BTreeMap<String, ScalarValue>> =
            latest_upserts.into_values().collect();
        rows_to_write.extend(key_order_fallback);

        if !rows_to_write.is_empty() {
            let cols: Vec<String> = meta.schema.iter().map(|f| f.name.clone()).collect();
            let batch = RowBatch::new(cols, rows_to_write);
            let path = format!("{table_name}/data/cdc-{}.parquet", Uuid::new_v4());
            let entry = self
                .store
                .write_data_file(&path, &meta.schema, &batch)
                .await?;
            added_files.push(entry);
        }

        if !added_files.is_empty() || !removed_files.is_empty() {
            self.catalog
                .commit_table(TableCommitProposal {
                    table_name: table_name.to_string(),
                    branch: branch.to_string(),
                    expected_snapshot_id: snap.snapshot_id,
                    added_files,
                    removed_files,
                    is_append_only: keys_to_delete.is_empty(),
                })
                .await?;
            let updated = self.catalog.get_table(table_name).await?;
            self.store.write_iceberg_metadata(&updated, branch).await?;
        }

        if max_offset > watermark {
            self.governance
                .set_cdc_offset(table_name, stream_id, max_offset);
        }

        Ok(serde_json::json!({
            "table": table_name,
            "stream_id": stream_id,
            "applied": applied,
            "upserts": upserts,
            "deletes": deletes,
            "skipped_duplicates": skipped_duplicates,
            "last_offset": max_offset
        }))
    }

    async fn ingest_csv(
        &self,
        table_name: &str,
        branch: &str,
        body: &str,
        on_error_continue: bool,
    ) -> Result<(usize, usize)> {
        let meta = self.catalog.get_table(table_name).await?;
        let snap = meta.current_snapshot(branch)?;
        let mut lines = body.lines().filter(|l| !l.trim().is_empty());
        let header_line = lines
            .next()
            .ok_or_else(|| RustLakeError::Execution("CSV input is empty".into()))?;
        let headers: Vec<String> = header_line
            .split(',')
            .map(|h| h.trim().trim_matches('"').to_string())
            .collect();
        let col_types: HashMap<&str, &ColumnType> = meta
            .schema
            .iter()
            .map(|f| (f.name.as_str(), &f.data_type))
            .collect();

        let mut good_rows = Vec::new();
        let mut bad_count = 0usize;
        for line in lines {
            let fields = split_csv_line(line);
            if fields.len() != headers.len() {
                if on_error_continue {
                    bad_count += 1;
                    continue;
                }
                return Err(RustLakeError::Execution(format!(
                    "CSV column count mismatch: expected {}, got {}",
                    headers.len(),
                    fields.len()
                )));
            }
            let mut row = BTreeMap::new();
            let mut failed = false;
            for (h, raw_v) in headers.iter().zip(fields.iter()) {
                let dt = col_types.get(h.as_str()).copied().unwrap_or(&ColumnType::Utf8);
                let trimmed = raw_v.trim();
                if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("null") {
                    row.insert(h.clone(), ScalarValue::Null);
                    continue;
                }
                let parsed = match dt {
                    ColumnType::Int64 => trimmed
                        .parse::<i64>()
                        .map(ScalarValue::Int64)
                        .map_err(|e| e.to_string()),
                    ColumnType::Float64 => trimmed
                        .parse::<f64>()
                        .map(ScalarValue::Float64)
                        .map_err(|e| e.to_string()),
                    ColumnType::Bool => trimmed
                        .parse::<bool>()
                        .map(ScalarValue::Bool)
                        .map_err(|e| e.to_string()),
                    ColumnType::Variant | ColumnType::Vector(_) => {
                        serde_json::from_str::<serde_json::Value>(trimmed)
                            .map(ScalarValue::Json)
                            .map_err(|e| e.to_string())
                    }
                    ColumnType::Date => rustlakedb_protocol::parse_iso_date_days(trimmed)
                        .map(ScalarValue::Date)
                        .ok_or_else(|| format!("invalid DATE literal '{trimmed}'")),
                    ColumnType::Decimal { scale, .. } => {
                        rustlakedb_protocol::parse_decimal_i128(trimmed, *scale)
                            .map(|v| ScalarValue::Decimal(v, *scale))
                            .ok_or_else(|| format!("invalid DECIMAL literal '{trimmed}'"))
                    }
                    ColumnType::Utf8 | ColumnType::TimestampTz => {
                        Ok(ScalarValue::Utf8(trimmed.to_string()))
                    }
                };
                match parsed {
                    Ok(sv) => {
                        row.insert(h.clone(), sv);
                    }
                    Err(e) => {
                        if on_error_continue {
                            bad_count += 1;
                            failed = true;
                            break;
                        }
                        return Err(RustLakeError::Execution(format!(
                            "CSV parse error for column '{h}': {e}"
                        )));
                    }
                }
            }
            if !failed {
                good_rows.push(row);
            }
        }

        let loaded = good_rows.len();
        if loaded > 0 {
            let cols: Vec<String> = meta.schema.iter().map(|f| f.name.clone()).collect();
            let batch = RowBatch::new(cols, good_rows);
            let path = format!("{table_name}/data/copy-csv-{}.parquet", Uuid::new_v4());
            let entry = self
                .store
                .write_data_file(&path, &meta.schema, &batch)
                .await?;
            self.catalog
                .commit_table(TableCommitProposal {
                    table_name: table_name.to_string(),
                    branch: branch.to_string(),
                    expected_snapshot_id: snap.snapshot_id,
                    added_files: vec![entry],
                    removed_files: vec![],
                    is_append_only: true,
                })
                .await?;
            let updated = self.catalog.get_table(table_name).await?;
            self.store.write_iceberg_metadata(&updated, branch).await?;
        }
        Ok((loaded, bad_count))
    }

    /// Wave 14 Write-Time Iceberg Hidden Partition Router:
    /// When `meta.partition_by` is configured (`region`, `days(ts)`, `bucket(N, id)`, `truncate(W, s)`),
    /// splits incoming rows into physical partition directories and stamps `DataFileEntry.partition_values`
    /// so Layer 0 partition pruning skips non-matching files in O(1) without touching Parquet!
    async fn write_partitioned_data_files(
        &self,
        meta: &IcebergTableMetadata,
        file_prefix: &str,
        batch: &RowBatch,
    ) -> Result<Vec<rustlakedb_catalog::DataFileEntry>> {
        if batch.num_rows() == 0 {
            return Ok(vec![]);
        }
        if meta.partition_by.is_empty() {
            let path = format!(
                "{}/data/{}-{}.parquet",
                meta.table_name,
                file_prefix,
                Uuid::new_v4()
            );
            return Ok(vec![
                self.store.write_data_file(&path, &meta.schema, batch).await?,
            ]);
        }

        type PartitionRowsMap = BTreeMap<Vec<(String, String)>, Vec<BTreeMap<String, ScalarValue>>>;
        let mut grouped: PartitionRowsMap = BTreeMap::new();
        for row in &batch.rows {
            let mut key = Vec::with_capacity(meta.partition_by.len());
            for spec in &meta.partition_by {
                let src_col = rustlakedb_catalog::partition_spec_source_col(spec);
                let raw_val = row
                    .get(&src_col)
                    .and_then(|v| v.to_pg_text())
                    .unwrap_or_else(|| "__HIVE_DEFAULT_PARTITION__".into());
                let (_, part_val) = rustlakedb_catalog::eval_partition_transform(spec, &raw_val);
                key.push((spec.clone(), part_val));
            }
            grouped.entry(key).or_default().push(row.clone());
        }

        let mut entries = Vec::with_capacity(grouped.len());
        for (part_kv, rows) in grouped {
            let dir_segs: Vec<String> = part_kv
                .iter()
                .map(|(spec, val)| {
                    let clean_spec = spec
                        .replace(['(', ')', ',', ' '], "_")
                        .trim_matches('_')
                        .to_string();
                    let clean_val = val.replace(['/', '\\', ' '], "_");
                    format!("{clean_spec}={clean_val}")
                })
                .collect();
            let path = format!(
                "{}/data/{}/{}-{}.parquet",
                meta.table_name,
                dir_segs.join("/"),
                file_prefix,
                Uuid::new_v4()
            );
            let sub_batch = RowBatch::new(batch.columns.clone(), rows);
            let mut entry = self
                .store
                .write_data_file(&path, &meta.schema, &sub_batch)
                .await?;
            for (spec, val) in part_kv {
                entry.partition_values.insert(spec, val);
            }
            entries.push(entry);
        }
        Ok(entries)
    }

    pub async fn execute_dag(&self, dag: StageDag) -> Result<QueryExecutionResult> {
        let mut stats = QueryExecutionStats::default();
        let mut stage_blocks: HashMap<u32, Vec<ShuffleBlockLocation>> = HashMap::new();
        let mut stage_skewed: HashMap<u32, Vec<usize>> = HashMap::new();
        let mut final_batches: Vec<RowBatch> = Vec::new();

        for stage in &dag.stages {
            // Cooperative in-flight query cancellation check between DAG stages (Wave 22)
            if self.governance.is_query_cancelled(&dag.query_id.0.to_string()) {
                return Err(RustLakeError::Execution(format!(
                    "query '{}' cancelled by user before stage {}",
                    dag.query_id, stage.stage_id
                )));
            }
            stats.stages_executed += 1;
            let leaf_splits = collect_leaf_splits(&stage.plan);

            let upstream_blocks: Vec<ShuffleBlockLocation> = stage
                .upstream_stages
                .iter()
                .flat_map(|sid| stage_blocks.get(sid).cloned().unwrap_or_default())
                .collect();

            // Build per-task execution specs with real AQE Coalescing & Skew Splitting (RFC-001)!
            struct PlannedTask {
                partition_id: usize,
                splits: Vec<IcebergSplit>,
                blocks: Vec<ShuffleBlockLocation>,
                reduce_parts: Vec<usize>,
            }

            let mut planned_tasks: Vec<PlannedTask> = Vec::new();
            if !leaf_splits.is_empty() {
                for (i, split) in leaf_splits.into_iter().enumerate() {
                    planned_tasks.push(PlannedTask {
                        partition_id: i,
                        splits: vec![split],
                        blocks: upstream_blocks.clone(),
                        reduce_parts: vec![],
                    });
                }
            } else if !stage.upstream_stages.is_empty() && stage.num_partitions > 1 {
                // Real AQE Dynamic Partition Coalescing: skip empty partitions (row_count == 0)!
                let mut non_empty_parts = Vec::new();
                for p in 0..stage.num_partitions {
                    let has_rows = upstream_blocks
                        .iter()
                        .any(|b| b.key.reduce_partition == p && b.row_count > 0);
                    if has_rows {
                        non_empty_parts.push(p);
                    } else {
                        stats.aqe_partitions_coalesced += 1;
                    }
                }
                if non_empty_parts.is_empty() {
                    non_empty_parts.push(0);
                }

                // Check if any upstream stage flagged skewed partitions on a HashJoin!
                let skewed_upstream: Vec<usize> = stage
                    .upstream_stages
                    .iter()
                    .flat_map(|sid| stage_skewed.get(sid).cloned().unwrap_or_default())
                    .collect();
                let is_join_stage = contains_hash_join(&stage.plan);

                for p in non_empty_parts {
                    if is_join_stage && skewed_upstream.contains(&p) && stage.upstream_stages.len() >= 2 {
                        // AQE Skew Join Split: split probe-side blocks into 2 sub-tasks and
                        // replicate the matching build-side blocks across both sub-tasks!
                        let probe_stage = stage.upstream_stages[0];
                        let probe_blocks: Vec<ShuffleBlockLocation> = upstream_blocks
                            .iter()
                            .filter(|b| b.key.stage_id == probe_stage && b.key.reduce_partition == p && b.row_count > 0)
                            .cloned()
                            .collect();
                        let other_blocks: Vec<ShuffleBlockLocation> = upstream_blocks
                            .iter()
                            .filter(|b| b.key.stage_id != probe_stage)
                            .cloned()
                            .collect();

                        if probe_blocks.len() >= 2 {
                            let mid = probe_blocks.len() / 2;
                            for chunk in [&probe_blocks[..mid], &probe_blocks[mid..]] {
                                let mut sub_blocks = chunk.to_vec();
                                sub_blocks.extend(other_blocks.clone());
                                planned_tasks.push(PlannedTask {
                                    partition_id: p,
                                    splits: vec![],
                                    blocks: sub_blocks,
                                    reduce_parts: vec![p],
                                });
                            }
                            stats.aqe_skew_splits_applied += 1;
                            continue;
                        }
                    }

                    planned_tasks.push(PlannedTask {
                        partition_id: p,
                        splits: vec![],
                        blocks: upstream_blocks.clone(),
                        reduce_parts: vec![p],
                    });
                }
            } else {
                for p in 0..std::cmp::max(1, stage.num_partitions) {
                    planned_tasks.push(PlannedTask {
                        partition_id: p,
                        splits: vec![],
                        blocks: upstream_blocks.clone(),
                        reduce_parts: vec![p],
                    });
                }
            }

            let num_tasks = planned_tasks.len();
            let mut initial_loads: HashMap<WorkerId, usize> = HashMap::new();
            let workers_snap = self.workers_snapshot();
            let healthy_snapshot: Vec<WorkerId> = workers_snap
                .iter()
                .filter(|w| w.is_healthy())
                .map(|w| w.id().clone())
                .collect();

            if healthy_snapshot.is_empty() {
                let _ = self.shuffle.cleanup_query(dag.query_id).await;
                return Err(RustLakeError::Execution(format!(
                    "no healthy workers available for stage {}",
                    stage.stage_id
                )));
            }

            // Pre-assign primary Rendezvous worker per task so all tasks in the stage
            // dispatch CONCURRENTLY across all worker nodes in true parallel Spark-style waves!
            let max_load = std::cmp::max(1, num_tasks.div_ceil(healthy_snapshot.len()));
            let mut task_assignments: Vec<(usize, PlannedTask, WorkerId)> =
                Vec::with_capacity(num_tasks);
            for (task_idx, pt) in planned_tasks.into_iter().enumerate() {
                let primary_id = if let Some(split) = pt.splits.first() {
                    assign_split_rendezvous(
                        &split.split_key(),
                        &healthy_snapshot,
                        &initial_loads,
                        max_load,
                    )
                    .expect("healthy_snapshot non-empty")
                    .clone()
                } else {
                    healthy_snapshot[task_idx % healthy_snapshot.len()].clone()
                };
                *initial_loads.entry(primary_id.clone()).or_insert(0) += 1;
                task_assignments.push((task_idx, pt, primary_id));
            }

            let stage_id = stage.stage_id;
            let stage_plan = &stage.plan;
            let stage_out_part = &stage.output_partitioning;
            let stage_shuf_mode = stage.shuffle_mode;
            let query_id = dag.query_id;
            let max_retries = self.max_task_retries;
            let spec_threshold_ms = self.speculative_threshold_ms.load(Ordering::Relaxed);
            let workers_ref = &workers_snap;

            // Fetch stage table metadata ONCE per stage; each task embeds ONLY the compact schema +
            // DataFileEntries for its own assigned splits (O(1) bytes per task, zero O(N^2) RAM amplification!).
            let mut stage_tables = Vec::new();
            collect_plan_tables(stage_plan, &mut stage_tables);
            let mut stage_metas: HashMap<String, rustlakedb_catalog::IcebergTableMetadata> =
                HashMap::new();
            for tbl in stage_tables {
                if let Ok(meta) = self.catalog.get_table(&tbl).await {
                    stage_metas.insert(tbl, meta);
                }
            }
            let stage_metas_ref = &stage_metas;
            // Billion-row OOM protection: cap concurrent in-flight split tasks to 4 per worker so
            // 200..20,000-split tables stream smoothly with flat worker RAM instead of spiking OOM.
            let max_inflight = (workers_ref.len() * 4).clamp(4, 32);
            let stage_sem = Arc::new(tokio::sync::Semaphore::new(max_inflight));

            let task_futs =
                task_assignments
                    .into_iter()
                    .map(|(task_idx, pt, primary_id)| {
                        let sem = stage_sem.clone();
                        async move {
                        let _permit = sem.acquire_owned().await.ok();
                        let mut attempt = 0u32;
                        let mut excluded_workers: Vec<WorkerId> = Vec::new();
                        let mut local_executed = 0usize;
                        let mut local_retried = 0usize;
                        let mut local_hedged = 0usize;

                        loop {
                            let primary_healthy = workers_ref
                                .iter()
                                .find(|w| *w.id() == primary_id)
                                .is_some_and(|w| w.is_healthy());
                            let chosen_id = if attempt == 0
                                && primary_healthy
                                && !excluded_workers.contains(&primary_id)
                            {
                                primary_id.clone()
                            } else {
                                let candidates: Vec<WorkerId> = workers_ref
                                    .iter()
                                    .filter(|w| {
                                        w.is_healthy() && !excluded_workers.contains(w.id())
                                    })
                                    .map(|w| w.id().clone())
                                    .collect();
                                if candidates.is_empty() {
                                    return Err(RustLakeError::Execution(format!(
                                        "no healthy workers remaining to execute stage {stage_id} partition {}",
                                        pt.partition_id
                                    )));
                                }
                                candidates[(task_idx + attempt as usize) % candidates.len()].clone()
                            };

                            let worker = workers_ref
                                .iter()
                                .find(|w| *w.id() == chosen_id)
                                .expect("worker exists")
                                .clone();

                            let mut task_meta_json: HashMap<String, serde_json::Value> =
                                HashMap::new();
                            if !stage_metas_ref.is_empty() {
                                let pt_paths: std::collections::HashSet<&str> =
                                    pt.splits.iter().map(|s| s.file_path.as_str()).collect();
                                for (tbl, full_meta) in stage_metas_ref {
                                    let mut slim = full_meta.clone();
                                    let latest_sid = slim.snapshots.keys().next_back().copied();
                                    let eq_deletes = latest_sid
                                        .and_then(|sid| slim.snapshots.get(&sid))
                                        .map(|s| s.equality_deletes.clone())
                                        .unwrap_or_default();
                                    let mut matched_by_first_sid: std::collections::BTreeMap<
                                        u64,
                                        Vec<rustlakedb_catalog::DataFileEntry>,
                                    > = std::collections::BTreeMap::new();
                                    let mut seen_paths = std::collections::HashSet::new();
                                    // Record earliest snapshot_id for each split (preserving Equality Delete sequence ordering)
                                    // while taking the latest DataFileEntry (for latest dv_path & stats).
                                    let mut first_sid_map: HashMap<String, u64> = HashMap::new();
                                    for (&sid, snap) in &slim.snapshots {
                                        for df in &snap.data_files {
                                            if pt_paths.contains(df.file_path.as_str()) {
                                                first_sid_map
                                                    .entry(df.file_path.clone())
                                                    .or_insert(sid);
                                            }
                                        }
                                    }
                                    for snap in slim.snapshots.values().rev() {
                                        for df in &snap.data_files {
                                            if pt_paths.contains(df.file_path.as_str())
                                                && seen_paths.insert(df.file_path.clone())
                                            {
                                                let fsid = first_sid_map
                                                    .get(&df.file_path)
                                                    .copied()
                                                    .or(latest_sid)
                                                    .unwrap_or(1);
                                                matched_by_first_sid
                                                    .entry(fsid)
                                                    .or_default()
                                                    .push(df.clone());
                                            }
                                        }
                                        if seen_paths.len() == pt_paths.len() {
                                            break;
                                        }
                                    }
                                    slim.snapshots.clear();
                                    for (fsid, files) in matched_by_first_sid {
                                        slim.snapshots.insert(
                                            fsid,
                                            rustlakedb_catalog::IcebergSnapshot {
                                                snapshot_id: fsid,
                                                parent_snapshot_id: None,
                                                timestamp_ms: 0,
                                                data_files: files,
                                                equality_deletes: Vec::new(),
                                                summary: HashMap::new(),
                                            },
                                        );
                                    }
                                    if let Some(sid) = latest_sid {
                                        slim.snapshots
                                            .entry(sid)
                                            .or_insert_with(|| rustlakedb_catalog::IcebergSnapshot {
                                                snapshot_id: sid,
                                                parent_snapshot_id: None,
                                                timestamp_ms: 0,
                                                data_files: Vec::new(),
                                                equality_deletes: Vec::new(),
                                                summary: HashMap::new(),
                                            })
                                            .equality_deletes = eq_deletes;
                                    }
                                    if let Ok(v) = serde_json::to_value(&slim) {
                                        task_meta_json.insert(tbl.clone(), v);
                                    }
                                }
                            }

                            let task_spec = TaskSpec {
                                attempt_id: TaskAttemptId {
                                    query_id,
                                    stage_id,
                                    partition_id: task_idx,
                                    attempt,
                                },
                                plan: stage_plan.clone(),
                                assigned_splits: pt.splits.clone(),
                                upstream_blocks: pt.blocks.clone(),
                                output_partitioning: stage_out_part.clone(),
                                output_shuffle_mode: stage_shuf_mode,
                                assigned_reduce_partitions: pt.reduce_parts.clone(),
                                table_metadata_json: task_meta_json,
                            };

                            local_executed += 1;

                            // Wave 9 Speculative Straggler Execution:
                            // If `speculative_threshold_ms > 0` on attempt 0 and a healthy peer exists,
                            // race a backup copy on the peer worker if primary exceeds the threshold!
                            let peer_worker = if spec_threshold_ms > 0 && attempt == 0 {
                                workers_ref
                                    .iter()
                                    .find(|w| *w.id() != chosen_id && w.is_healthy())
                                    .cloned()
                            } else {
                                None
                            };

                            let exec_outcome = if let Some(backup) = peer_worker {
                                let primary_fut = worker.execute_task(task_spec.clone());
                                tokio::pin!(primary_fut);
                                tokio::select! {
                                    res = &mut primary_fut => res,
                                    _ = tokio::time::sleep(Duration::from_millis(spec_threshold_ms)) => {
                                        let mut backup_spec = task_spec.clone();
                                        backup_spec.attempt_id.attempt = 99;
                                        local_hedged += 1;
                                        local_executed += 1;
                                        let backup_fut = backup.execute_task(backup_spec);
                                        tokio::select! {
                                            res = &mut primary_fut => res,
                                            res = backup_fut => res,
                                        }
                                    }
                                }
                            } else {
                                worker.execute_task(task_spec).await
                            };

                            match exec_outcome {
                                Ok(rep) => {
                                    return Ok((rep, local_executed, local_retried, local_hedged))
                                }
                                Err(RustLakeError::WorkerFailed { worker_id, reason }) => {
                                    self.governance
                                        .worker_rpc_timeouts_total
                                        .fetch_add(1, Ordering::Relaxed);
                                    tracing::warn!(
                                        stage = stage_id,
                                        partition = pt.partition_id,
                                        attempt,
                                        worker = %worker_id,
                                        %reason,
                                        "task attempt failed; rescheduling on healthy worker"
                                    );
                                    excluded_workers.push(WorkerId::new(worker_id));
                                    attempt += 1;
                                    local_retried += 1;
                                    if attempt > max_retries {
                                        return Err(RustLakeError::Execution(format!(
                                            "stage {stage_id} partition {} exceeded max retries ({max_retries})",
                                            pt.partition_id
                                        )));
                                    }
                                }
                                Err(e) => return Err(e),
                            }
                        }
                        }
                    });

            let results = futures::future::join_all(task_futs).await;
            let mut stage_produced_blocks = Vec::new();
            let mut stage_metrics: HashMap<usize, PartitionMetrics> = HashMap::new();

            for res in results {
                let (report, exec_cnt, retry_cnt, hedge_cnt) = match res {
                    Ok(v) => v,
                    Err(e) => {
                        let _ = self.shuffle.cleanup_query(dag.query_id).await;
                        return Err(e);
                    }
                };
                stats.tasks_executed += exec_cnt;
                stats.tasks_retried += retry_cnt;
                stats.speculative_hedges += hedge_cnt;

                for m in report.partition_metrics {
                    let entry = stage_metrics
                        .entry(m.reduce_partition)
                        .or_insert(PartitionMetrics {
                            reduce_partition: m.reduce_partition,
                            row_count: 0,
                            byte_size: 0,
                        });
                    entry.row_count += m.row_count;
                    entry.byte_size += m.byte_size;
                    stats.total_shuffled_bytes += m.byte_size;
                }
                stage_produced_blocks.extend(report.produced_blocks);
                if let Some(batch) = report.final_output {
                    final_batches.push(batch);
                }
            }

            if stage.output_partitioning.is_some() {
                let skewed = detect_skewed_partitions(&stage_metrics);
                if !skewed.is_empty() {
                    stage_skewed.insert(stage.stage_id, skewed.clone());
                    stats.skewed_partitions_detected.extend(skewed);
                }
                stage_blocks.insert(stage.stage_id, stage_produced_blocks);
            }
        }

        self.shuffle.cleanup_query(dag.query_id).await?;

        let mut merged_cols = Vec::new();
        let mut merged_rows = Vec::new();
        for b in final_batches {
            if merged_cols.is_empty() && !b.columns.is_empty() {
                merged_cols = b.columns;
            }
            merged_rows.extend(b.rows);
        }

        let row_count = merged_rows.len();
        Ok(QueryExecutionResult {
            command_tag: format!("SELECT {row_count}"),
            dag: Some(dag),
            batch: RowBatch::new(merged_cols, merged_rows),
            stats,
        })
    }
}

fn contains_hash_join(node: &PhysicalNode) -> bool {
    match node {
        PhysicalNode::HashJoin { .. } => true,
        PhysicalNode::Filter { input, .. }
        | PhysicalNode::Project { input, .. }
        | PhysicalNode::Distinct { input }
        | PhysicalNode::Sort { input, .. }
        | PhysicalNode::Limit { input, .. }
        | PhysicalNode::TopN { input, .. }
        | PhysicalNode::HashAggregate { input, .. }
        | PhysicalNode::Window { input, .. }
        | PhysicalNode::Exchange { input, .. } => contains_hash_join(input),
        PhysicalNode::UnionAll { inputs, .. } => inputs.iter().any(contains_hash_join),
        PhysicalNode::SetOp { left, right, .. } => {
            contains_hash_join(left) || contains_hash_join(right)
        }
        _ => false,
    }
}

fn collect_leaf_splits(node: &PhysicalNode) -> Vec<IcebergSplit> {
    match node {
        PhysicalNode::IcebergScan { splits, .. } => splits.clone(),
        PhysicalNode::Filter { input, .. }
        | PhysicalNode::Project { input, .. }
        | PhysicalNode::Distinct { input }
        | PhysicalNode::Sort { input, .. }
        | PhysicalNode::Limit { input, .. }
        | PhysicalNode::TopN { input, .. }
        | PhysicalNode::HashAggregate { input, .. }
        | PhysicalNode::Window { input, .. }
        | PhysicalNode::Exchange { input, .. } => collect_leaf_splits(input),
        PhysicalNode::HashJoin { left, right, .. }
        | PhysicalNode::SetOp { left, right, .. } => {
            let mut s = collect_leaf_splits(left);
            s.extend(collect_leaf_splits(right));
            s
        }
        PhysicalNode::UnionAll { inputs, .. } => {
            inputs.iter().flat_map(collect_leaf_splits).collect()
        }
        PhysicalNode::ShuffleRead { .. } => vec![],
    }
}

fn collect_plan_tables(node: &PhysicalNode, out: &mut Vec<String>) {
    match node {
        PhysicalNode::IcebergScan { table_name, .. } => {
            if !out.contains(table_name) {
                out.push(table_name.clone());
            }
        }
        PhysicalNode::Filter { input, .. }
        | PhysicalNode::Project { input, .. }
        | PhysicalNode::Distinct { input }
        | PhysicalNode::Sort { input, .. }
        | PhysicalNode::Limit { input, .. }
        | PhysicalNode::TopN { input, .. }
        | PhysicalNode::HashAggregate { input, .. }
        | PhysicalNode::Window { input, .. }
        | PhysicalNode::Exchange { input, .. } => collect_plan_tables(input, out),
        PhysicalNode::HashJoin { left, right, .. }
        | PhysicalNode::SetOp { left, right, .. } => {
            collect_plan_tables(left, out);
            collect_plan_tables(right, out);
        }
        PhysicalNode::UnionAll { inputs, .. } => {
            for i in inputs {
                collect_plan_tables(i, out);
            }
        }
        PhysicalNode::ShuffleRead { .. } => {}
    }
}

fn collect_dag_tables(dag: &StageDag) -> Vec<String> {
    fn walk(node: &PhysicalNode, out: &mut Vec<String>) {
        match node {
            PhysicalNode::IcebergScan { table_name, .. } => {
                if !out.contains(table_name) {
                    out.push(table_name.clone());
                }
            }
            PhysicalNode::Filter { input, .. }
            | PhysicalNode::Project { input, .. }
            | PhysicalNode::Distinct { input }
            | PhysicalNode::Sort { input, .. }
            | PhysicalNode::Limit { input, .. }
            | PhysicalNode::TopN { input, .. }
            | PhysicalNode::HashAggregate { input, .. }
            | PhysicalNode::Window { input, .. }
            | PhysicalNode::Exchange { input, .. } => walk(input, out),
            PhysicalNode::HashJoin { left, right, .. }
            | PhysicalNode::SetOp { left, right, .. } => {
                walk(left, out);
                walk(right, out);
            }
            PhysicalNode::UnionAll { inputs, .. } => {
                for inp in inputs {
                    walk(inp, out);
                }
            }
            PhysicalNode::ShuffleRead { .. } => {}
        }
    }
    let mut out = Vec::new();
    for s in &dag.stages {
        walk(&s.plan, &mut out);
    }
    out
}

fn inject_rls_into_dag(dag: &mut StageDag, session: &SessionContext, gov: &GovernanceState) {
    if session.is_superuser() {
        return;
    }
    fn walk(node: &mut PhysicalNode, session: &SessionContext, gov: &GovernanceState) {
        match node {
            PhysicalNode::IcebergScan {
                table_name,
                pushed_filter,
                projection,
                ..
            } => {
                if let Some(policy) = gov.get_rls_policy(session, table_name) {
                    // Ensure columns referenced by RLS policy are included if projection pushdown narrowed them.
                    if !projection.is_empty() {
                        collect_filter_cols_vec(&policy, projection);
                    }
                    *pushed_filter = Some(match pushed_filter.take() {
                        Some(existing) => FilterExpr::And(Box::new(existing), Box::new(policy)),
                        None => policy,
                    });
                }
            }
            PhysicalNode::Filter { input, .. }
            | PhysicalNode::Project { input, .. }
            | PhysicalNode::Distinct { input }
            | PhysicalNode::Sort { input, .. }
            | PhysicalNode::Limit { input, .. }
            | PhysicalNode::TopN { input, .. }
            | PhysicalNode::HashAggregate { input, .. }
            | PhysicalNode::Window { input, .. }
            | PhysicalNode::Exchange { input, .. } => walk(input, session, gov),
            PhysicalNode::HashJoin { left, right, .. }
            | PhysicalNode::SetOp { left, right, .. } => {
                walk(left, session, gov);
                walk(right, session, gov);
            }
            PhysicalNode::UnionAll { inputs, .. } => {
                for inp in inputs {
                    walk(inp, session, gov);
                }
            }
            PhysicalNode::ShuffleRead { .. } => {}
        }
    }
    for s in &mut dag.stages {
        walk(&mut s.plan, session, gov);
    }
}

fn collect_filter_cols_vec(expr: &FilterExpr, out: &mut Vec<String>) {
    match expr {
        FilterExpr::Eq { column, .. }
        | FilterExpr::NotEq { column, .. }
        | FilterExpr::Gt { column, .. }
        | FilterExpr::GtEq { column, .. }
        | FilterExpr::Lt { column, .. }
        | FilterExpr::LtEq { column, .. }
        | FilterExpr::IsNull { column }
        | FilterExpr::IsNotNull { column }
        | FilterExpr::InList { column, .. }
        | FilterExpr::Like { column, .. }
        | FilterExpr::JsonPathEq { column, .. }
        | FilterExpr::JsonContains { column, .. }
        | FilterExpr::JsonHasKey { column, .. } => {
            if !out.contains(column) {
                out.push(column.clone());
            }
        }
        FilterExpr::ColCmp { left, right, .. } => {
            if !out.contains(left) {
                out.push(left.clone());
            }
            if !out.contains(right) {
                out.push(right.clone());
            }
        }
        FilterExpr::And(a, b) | FilterExpr::Or(a, b) => {
            collect_filter_cols_vec(a, out);
            collect_filter_cols_vec(b, out);
        }
        FilterExpr::Not(inner) => collect_filter_cols_vec(inner, out),
        FilterExpr::LiteralBool(_) => {}
    }
}

fn track_hot_json_paths_in_dag(dag: &StageDag, gov: &GovernanceState) {
    let tables = collect_dag_tables(dag);
    let primary_table = match tables.first() {
        Some(t) => t.as_str(),
        None => return,
    };
    fn walk_filter(expr: &FilterExpr, table: &str, gov: &GovernanceState) {
        match expr {
            FilterExpr::JsonPathEq {
                column, json_path, ..
            } => gov.record_hot_json_path(table, column, json_path),
            FilterExpr::And(a, b) | FilterExpr::Or(a, b) => {
                walk_filter(a, table, gov);
                walk_filter(b, table, gov);
            }
            FilterExpr::Not(i) => walk_filter(i, table, gov),
            _ => {}
        }
    }
    fn walk_node(node: &PhysicalNode, table: &str, gov: &GovernanceState) {
        match node {
            PhysicalNode::IcebergScan {
                table_name,
                pushed_filter,
                ..
            } => {
                if let Some(f) = pushed_filter {
                    walk_filter(f, table_name, gov);
                }
            }
            PhysicalNode::Project { input, exprs } => {
                for e in exprs {
                    if let ColumnExpr::JsonPath { column, path, .. } = e {
                        gov.record_hot_json_path(table, column, path);
                    }
                }
                walk_node(input, table, gov);
            }
            PhysicalNode::HashAggregate {
                input, group_by, ..
            } => {
                for g in group_by {
                    if let ColumnExpr::JsonPath { column, path, .. } = g {
                        gov.record_hot_json_path(table, column, path);
                    }
                }
                walk_node(input, table, gov);
            }
            PhysicalNode::Filter { input, predicate } => {
                walk_filter(predicate, table, gov);
                walk_node(input, table, gov);
            }
            PhysicalNode::Distinct { input }
            | PhysicalNode::Sort { input, .. }
            | PhysicalNode::Limit { input, .. }
            | PhysicalNode::TopN { input, .. }
            | PhysicalNode::Window { input, .. }
            | PhysicalNode::Exchange { input, .. } => walk_node(input, table, gov),
            PhysicalNode::HashJoin { left, right, .. }
            | PhysicalNode::SetOp { left, right, .. } => {
                walk_node(left, table, gov);
                walk_node(right, table, gov);
            }
            PhysicalNode::UnionAll { inputs, .. } => {
                for inp in inputs {
                    walk_node(inp, table, gov);
                }
            }
            PhysicalNode::ShuffleRead { .. } => {}
        }
    }
    for s in &dag.stages {
        walk_node(&s.plan, primary_table, gov);
    }
}

fn coerce_json_value(
    val: &serde_json::Value,
    dt: &ColumnType,
) -> std::result::Result<ScalarValue, String> {
    match dt {
        ColumnType::Int64 => val
            .as_i64()
            .map(ScalarValue::Int64)
            .ok_or_else(|| format!("expected integer, got {val}")),
        ColumnType::Float64 => val
            .as_f64()
            .map(ScalarValue::Float64)
            .ok_or_else(|| format!("expected float, got {val}")),
        ColumnType::Bool => val
            .as_bool()
            .map(ScalarValue::Bool)
            .ok_or_else(|| format!("expected bool, got {val}")),
        ColumnType::Variant | ColumnType::Vector(_) => Ok(ScalarValue::Json(val.clone())),
        ColumnType::Date => val
            .as_str()
            .and_then(rustlakedb_protocol::parse_iso_date_days)
            .map(ScalarValue::Date)
            .ok_or_else(|| format!("expected ISO date YYYY-MM-DD, got {val}")),
        ColumnType::Decimal { scale, .. } => {
            let s = match val {
                serde_json::Value::String(s) => s.clone(),
                other => other.to_string(),
            };
            rustlakedb_protocol::parse_decimal_i128(&s, *scale)
                .map(|v| ScalarValue::Decimal(v, *scale))
                .ok_or_else(|| format!("expected decimal, got {val}"))
        }
        ColumnType::Utf8 | ColumnType::TimestampTz => match val {
            serde_json::Value::String(s) => Ok(ScalarValue::Utf8(s.clone())),
            other => Ok(ScalarValue::Utf8(other.to_string())),
        },
    }
}

fn split_csv_line(line: &str) -> Vec<String> {
    let mut fields = Vec::new();
    let mut cur = String::new();
    let chars: Vec<char> = line.chars().collect();
    let mut i = 0;
    let mut in_quotes = false;
    let mut at_field_start = true;
    while i < chars.len() {
        let ch = chars[i];
        if in_quotes {
            if ch == '"' {
                if i + 1 < chars.len() && chars[i + 1] == '"' {
                    cur.push('"');
                    i += 2;
                    continue;
                }
                in_quotes = false;
            } else {
                cur.push(ch);
            }
        } else if at_field_start && ch == '"' {
            in_quotes = true;
            at_field_start = false;
        } else if ch == ',' {
            fields.push(std::mem::take(&mut cur));
            at_field_start = true;
        } else {
            cur.push(ch);
            at_field_start = false;
        }
        i += 1;
    }
    fields.push(cur);
    fields
}

fn cmp_scalar_values(a: &ScalarValue, b: &ScalarValue) -> std::cmp::Ordering {
    match (a, b) {
        (ScalarValue::Null, ScalarValue::Null) => std::cmp::Ordering::Equal,
        (ScalarValue::Null, _) => std::cmp::Ordering::Less,
        (_, ScalarValue::Null) => std::cmp::Ordering::Greater,
        (ScalarValue::Int64(x), ScalarValue::Int64(y)) => x.cmp(y),
        (ScalarValue::Float64(x), ScalarValue::Float64(y)) => {
            x.partial_cmp(y).unwrap_or(std::cmp::Ordering::Equal)
        }
        (ScalarValue::Utf8(x), ScalarValue::Utf8(y)) => x.cmp(y),
        (ScalarValue::Bool(x), ScalarValue::Bool(y)) => x.cmp(y),
        _ => std::cmp::Ordering::Equal,
    }
}

fn find_matching_paren(s: &str, open_idx: usize) -> Option<usize> {
    let mut depth = 0usize;
    for (offset, ch) in s[open_idx..].char_indices() {
        if ch == '(' {
            depth += 1;
        } else if ch == ')' {
            depth -= 1;
            if depth == 0 {
                return Some(open_idx + offset);
            }
        }
    }
    None
}

/// Wave 12 Correlated `EXISTS` / `NOT EXISTS` Decorrelator:
/// Rewrites `EXISTS (SELECT 1 FROM inner i WHERE i.fk = outer.pk [AND extra])` into
/// `(outer.pk, "SELECT i.fk FROM inner i [WHERE extra]")` so it executes via distributed semi-join!
fn try_decorrelate_exists(outer_prefix: &str, sub_sql: &str) -> Option<(String, String)> {
    let outer_upper = outer_prefix.to_uppercase();
    let from_pos = outer_upper.rfind(" FROM ")?;
    let after_from = outer_prefix[from_pos + 6..].trim();
    let outer_tokens: Vec<&str> = after_from.split_whitespace().collect();
    if outer_tokens.is_empty() {
        return None;
    }
    let outer_table = outer_tokens[0].trim_matches('"');
    let outer_alias = if outer_tokens.len() >= 3 && outer_tokens[1].eq_ignore_ascii_case("AS") {
        outer_tokens[2].trim_matches('"')
    } else if outer_tokens.len() >= 2
        && !outer_tokens[1].eq_ignore_ascii_case("WHERE")
        && !outer_tokens[1].eq_ignore_ascii_case("JOIN")
    {
        outer_tokens[1].trim_matches('"')
    } else {
        outer_table
    };

    let sub_upper = sub_sql.to_uppercase();
    let sub_from_pos = sub_upper.find(" FROM ")?;
    let sub_where_pos = sub_upper.find(" WHERE ")?;
    let from_clause = sub_sql[sub_from_pos + 6..sub_where_pos].trim();
    let where_clause = sub_sql[sub_where_pos + 7..].trim();

    let outer_dot = format!("{outer_alias}.");
    let outer_tbl_dot = format!("{outer_table}.");
    if !where_clause.contains(&outer_dot) && !where_clause.contains(&outer_tbl_dot) {
        return None;
    }

    // Split top-level AND conjuncts inside the correlated WHERE clause
    let conjuncts: Vec<&str> = where_clause.split(" AND ").collect();
    let mut corr_outer_col: Option<String> = None;
    let mut corr_inner_col: Option<String> = None;
    let mut remaining = Vec::new();
    for part in conjuncts {
        let trimmed = part.trim();
        if corr_outer_col.is_none()
            && let Some((lhs, rhs)) = trimmed.split_once('=')
        {
            let l = lhs.trim();
            let r = rhs.trim();
            if l.starts_with(&outer_dot) || l.starts_with(&outer_tbl_dot) {
                corr_outer_col = Some(l.to_string());
                corr_inner_col = Some(r.to_string());
                continue;
            }
            if r.starts_with(&outer_dot) || r.starts_with(&outer_tbl_dot) {
                corr_outer_col = Some(r.to_string());
                corr_inner_col = Some(l.to_string());
                continue;
            }
        }
        remaining.push(trimmed);
    }

    let outer_col = corr_outer_col?;
    let inner_col = corr_inner_col?;
    let rebuilt = if remaining.is_empty() {
        format!("SELECT {inner_col} FROM {from_clause}")
    } else {
        format!(
            "SELECT {inner_col} FROM {from_clause} WHERE {}",
            remaining.join(" AND ")
        )
    };
    Some((outer_col, rebuilt))
}

fn eval_merge_cond(
    cond: Option<&(String, String, String)>,
    src_row: &BTreeMap<String, ScalarValue>,
    tgt_row: &BTreeMap<String, ScalarValue>,
) -> bool {
    let Some((col, op, lit)) = cond else {
        return true;
    };
    let val = src_row.get(col).or_else(|| tgt_row.get(col));
    let Some(sv) = val else {
        return false;
    };
    if let (Some(a), Ok(b)) = (sv.as_f64(), lit.parse::<f64>()) {
        return match op.as_str() {
            "=" => (a - b).abs() < 1e-9,
            "!=" | "<>" => (a - b).abs() >= 1e-9,
            ">" => a > b,
            ">=" => a >= b,
            "<" => a < b,
            "<=" => a <= b,
            _ => false,
        };
    }
    let s = sv.to_pg_text().unwrap_or_default();
    match op.as_str() {
        "=" => s == *lit,
        "!=" | "<>" => s != *lit,
        ">" => s.as_str() > lit.as_str(),
        ">=" => s.as_str() >= lit.as_str(),
        "<" => s.as_str() < lit.as_str(),
        "<=" => s.as_str() <= lit.as_str(),
        _ => false,
    }
}

fn replace_table_word(sql: &str, from_word: &str, to_word: &str) -> String {
    let mut out = String::with_capacity(sql.len() + 16);
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    let mut in_single = false;
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            in_single = !in_single;
            out.push('\'');
            i += 1;
            continue;
        }
        if !in_single && (bytes[i].is_ascii_alphabetic() || bytes[i] == b'_') {
            let start = i;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            let tok = &sql[start..i];
            let prev_is_dot = start > 0 && bytes[start - 1] == b'.';
            if !prev_is_dot && tok.eq_ignore_ascii_case(from_word) {
                out.push_str(to_word);
            } else {
                out.push_str(tok);
            }
        } else {
            out.push(bytes[i] as char);
            i += 1;
        }
    }
    out
}

fn extract_primary_from_table(sql: &str) -> Option<String> {
    let upper = sql.to_uppercase();
    let pos = upper.find(" FROM ")?;
    let rest = sql[pos + " FROM ".len()..].trim();
    let tok = rest
        .split(|c: char| c.is_whitespace() || c == ',' || c == ';')
        .next()?;
    if tok.is_empty() {
        None
    } else {
        Some(rustlakedb_catalog::normalize_table_name(tok))
    }
}

/// Detects skewed reduce partitions (> 3x median row_count OR > 3x median byte_size) at AQE barriers.
/// Checking both row_count and byte_size catches repeated-key skew even when Zstd compresses it heavily!
fn detect_skewed_partitions(metrics: &HashMap<usize, PartitionMetrics>) -> Vec<usize> {
    let non_empty: Vec<&PartitionMetrics> = metrics.values().filter(|m| m.row_count > 0).collect();
    if non_empty.len() < 2 {
        return vec![];
    }
    let mut row_counts: Vec<usize> = non_empty.iter().map(|m| m.row_count).collect();
    let mut byte_sizes: Vec<usize> = non_empty.iter().map(|m| m.byte_size).collect();
    row_counts.sort_unstable();
    byte_sizes.sort_unstable();
    let mid = (non_empty.len() - 1) / 2;
    let median_rows = row_counts[mid];
    let median_bytes = byte_sizes[mid];
    non_empty
        .into_iter()
        .filter(|m| {
            m.row_count > median_rows.saturating_mul(3)
                || m.byte_size > median_bytes.saturating_mul(3)
        })
        .map(|m| m.reduce_partition)
        .collect()
}

impl Coordinator {
    /// Evaluates `SELECT * FROM UNNEST(ARRAY[...])` and `SELECT <cols>, JSONB_ARRAY_ELEMENTS(col->'path') AS alias FROM <table>` (Wave 32).
    async fn try_execute_unnest(
        &self,
        sql: &str,
        branch: &str,
        session: &SessionContext,
    ) -> Result<Option<QueryExecutionResult>> {
        let lower = sql.to_lowercase();
        // Form 1: `SELECT * FROM UNNEST(ARRAY[1, 2, 3]) [AS t(val)]`
        if let Some(arr_pos) = lower.find("unnest(array[") {
            let after = &sql[arr_pos + "unnest(array[".len()..];
            if let Some(end_bracket) = after.find(']') {
                let items_str = &after[..end_bracket];
                let mut rows = Vec::new();
                for item in items_str.split(',') {
                    let t = item.trim();
                    if t.is_empty() {
                        continue;
                    }
                    let val = if let Some(s) = t.strip_prefix('\'').and_then(|x| x.strip_suffix('\'')) {
                        ScalarValue::Utf8(s.to_string())
                    } else if let Ok(i) = t.parse::<i64>() {
                        ScalarValue::Int64(i)
                    } else if let Ok(f) = t.parse::<f64>() {
                        ScalarValue::Float64(f)
                    } else {
                        ScalarValue::Utf8(t.to_string())
                    };
                    rows.push(BTreeMap::from([("unnest".into(), val)]));
                }
                let n = rows.len();
                return Ok(Some(QueryExecutionResult {
                    command_tag: format!("SELECT {n}"),
                    dag: None,
                    batch: RowBatch::new(vec!["unnest".into()], rows),
                    stats: QueryExecutionStats::default(),
                }));
            }
        }
        // Form 2: `SELECT <prefix_cols>, JSONB_ARRAY_ELEMENTS(<json_col>->'<path>') [AS <alias>] FROM <table>`
        let fn_marker = if lower.contains("jsonb_array_elements(") {
            "jsonb_array_elements("
        } else if lower.contains("unnest(") {
            "unnest("
        } else {
            return Ok(None);
        };
        let Some(fn_pos) = lower.find(fn_marker) else {
            return Ok(None);
        };
        let Some(from_pos) = lower.find(" from ") else {
            return Ok(None);
        };
        if fn_pos > from_pos {
            return Ok(None);
        }
        let after_fn = &sql[fn_pos + fn_marker.len()..from_pos];
        let Some(close_p) = after_fn.find(')') else {
            return Ok(None);
        };
        let arg_expr = after_fn[..close_p].trim();
        let after_close = after_fn[close_p + 1..].trim();
        let out_alias = if let Some(rest) = after_close
            .strip_prefix("AS ")
            .or_else(|| after_close.strip_prefix("as "))
        {
            rest.split_whitespace().next().unwrap_or("element").trim_matches('"').to_string()
        } else {
            "element".to_string()
        };
        let (json_col, json_path) = if let Some((c, p)) = arg_expr.split_once("->>").or_else(|| arg_expr.split_once("->")) {
            (c.trim().trim_matches('"').to_string(), Some(p.trim().trim_matches('\'').to_string()))
        } else {
            (arg_expr.trim().trim_matches('"').to_string(), None)
        };
        let prefix_select = sql[..fn_pos]
            .trim()
            .strip_prefix("SELECT ")
            .or_else(|| sql[..fn_pos].trim().strip_prefix("select "))
            .unwrap_or("")
            .trim()
            .trim_end_matches(',');
        let keep_cols: Vec<String> = prefix_select
            .split(',')
            .map(|c| c.trim().trim_matches('"').to_string())
            .filter(|c| !c.is_empty())
            .collect();
        let from_tail = sql[from_pos..].trim();
        let base_sql = format!("SELECT * {from_tail}");
        let base_res = Box::pin(self.execute_sql_inner(&base_sql, branch, session)).await?;

        let mut out_cols = keep_cols.clone();
        out_cols.push(out_alias.clone());
        let mut out_rows = Vec::new();
        for row in &base_res.batch.rows {
            let arr_val = match row.get(&json_col) {
                Some(ScalarValue::Json(doc)) => match &json_path {
                    Some(p) => doc.get(p).and_then(|v| v.as_array()).cloned(),
                    None => doc.as_array().cloned(),
                },
                Some(ScalarValue::Utf8(s)) => serde_json::from_str::<serde_json::Value>(s)
                    .ok()
                    .and_then(|doc| match &json_path {
                        Some(p) => doc.get(p).and_then(|v| v.as_array()).cloned(),
                        None => doc.as_array().cloned(),
                    }),
                _ => None,
            };
            if let Some(elems) = arr_val {
                for el in elems {
                    let mut nr = BTreeMap::new();
                    for kc in &keep_cols {
                        nr.insert(kc.clone(), row.get(kc).cloned().unwrap_or(ScalarValue::Null));
                    }
                    let sv = match el {
                        serde_json::Value::String(s) => ScalarValue::Utf8(s),
                        serde_json::Value::Number(n) => {
                            if let Some(i) = n.as_i64() {
                                ScalarValue::Int64(i)
                            } else {
                                ScalarValue::Float64(n.as_f64().unwrap_or(0.0))
                            }
                        }
                        serde_json::Value::Bool(b) => ScalarValue::Bool(b),
                        serde_json::Value::Null => ScalarValue::Null,
                        other => ScalarValue::Json(other),
                    };
                    nr.insert(out_alias.clone(), sv);
                    out_rows.push(nr);
                }
            }
        }
        let n = out_rows.len();
        Ok(Some(QueryExecutionResult {
            command_tag: format!("SELECT {n}"),
            dag: None,
            batch: RowBatch::new(out_cols, out_rows),
            stats: base_res.stats,
        }))
    }

    /// Wave 37: Fixed-point `WITH RECURSIVE <cte> [(cols)] AS (<anchor> UNION [ALL] <recursive>) <outer>`
    /// evaluator supporting org hierarchies, bill-of-materials, graph reachability, and series generation.
    async fn try_execute_recursive_cte(
        &self,
        sql: &str,
        branch: &str,
        session: &SessionContext,
    ) -> Result<Option<QueryExecutionResult>> {
        let trimmed = sql.trim().trim_end_matches(';').trim();
        let after_kw = trimmed["WITH RECURSIVE ".len()..].trim();
        let upper = after_kw.to_uppercase();
        let Some(as_pos) = upper.find(" AS ") else {
            return Ok(None);
        };
        let header = after_kw[..as_pos].trim();
        let (cte_name, explicit_cols): (String, Vec<String>) = if let Some(lp) = header.find('(') {
            let rp = header.rfind(')').unwrap_or(header.len());
            let name = header[..lp].trim().trim_matches('"').to_string();
            let cols = header[lp + 1..rp]
                .split(',')
                .map(|c| c.trim().trim_matches('"').to_string())
                .filter(|c| !c.is_empty())
                .collect();
            (name, cols)
        } else {
            (header.trim_matches('"').to_string(), Vec::new())
        };

        let after_as = after_kw[as_pos + 4..].trim();
        if !after_as.starts_with('(') {
            return Ok(None);
        }
        let mut depth = 0i32;
        let mut close_idx = None;
        for (i, ch) in after_as.char_indices() {
            match ch {
                '(' => depth += 1,
                ')' => {
                    depth -= 1;
                    if depth == 0 {
                        close_idx = Some(i);
                        break;
                    }
                }
                _ => {}
            }
        }
        let Some(end_paren) = close_idx else {
            return Ok(None);
        };
        let cte_body = after_as[1..end_paren].trim();
        let outer_sql = after_as[end_paren + 1..].trim();
        if outer_sql.is_empty() {
            return Ok(None);
        }

        // Split `cte_body` at top-level `UNION ALL` or `UNION`.
        let body_upper = cte_body.to_uppercase();
        let mut d = 0i32;
        let mut split_info: Option<(usize, usize, bool)> = None;
        let bbytes = body_upper.as_bytes();
        for i in 0..bbytes.len() {
            match bbytes[i] {
                b'(' => d += 1,
                b')' => d -= 1,
                _ if d == 0 && body_upper[i..].starts_with(" UNION ALL ") => {
                    split_info = Some((i, " UNION ALL ".len(), false));
                    break;
                }
                _ if d == 0 && body_upper[i..].starts_with(" UNION ") => {
                    split_info = Some((i, " UNION ".len(), true));
                    break;
                }
                _ => {}
            }
        }
        let Some((u_pos, u_len, is_distinct)) = split_info else {
            return Ok(None);
        };
        let anchor_sql = cte_body[..u_pos].trim();
        let recursive_sql = cte_body[u_pos + u_len..].trim();

        // 1. Evaluate anchor term.
        let anchor_res =
            Box::pin(self.execute_sql_with_session(anchor_sql, branch, session)).await?;
        let col_names: Vec<String> = if !explicit_cols.is_empty() {
            explicit_cols
        } else {
            anchor_res.batch.columns.clone()
        };
        if col_names.is_empty() {
            return Ok(Some(anchor_res));
        }

        let normalize_rows = |batch: &RowBatch| -> Vec<BTreeMap<String, ScalarValue>> {
            batch
                .rows
                .iter()
                .map(|r| {
                    let mut out = BTreeMap::new();
                    for (idx, dst_col) in col_names.iter().enumerate() {
                        let val = r
                            .get(dst_col)
                            .or_else(|| batch.columns.get(idx).and_then(|src| r.get(src)))
                            .cloned()
                            .unwrap_or(ScalarValue::Null);
                        out.insert(dst_col.clone(), val);
                    }
                    out
                })
                .collect()
        };

        let mut all_rows = Vec::new();
        let mut seen = std::collections::HashSet::new();
        let mut working_rows = Vec::new();
        for r in normalize_rows(&anchor_res.batch) {
            if is_distinct {
                let key = serde_json::to_string(&r).unwrap_or_default();
                if !seen.insert(key) {
                    continue;
                }
            }
            all_rows.push(r.clone());
            working_rows.push(r);
        }

        let schema: Vec<FieldSchema> = col_names
            .iter()
            .enumerate()
            .map(|(i, c)| {
                let dt = match all_rows.first().and_then(|r| r.get(c)) {
                    Some(ScalarValue::Int64(_)) => ColumnType::Int64,
                    Some(ScalarValue::Float64(_)) => ColumnType::Float64,
                    Some(ScalarValue::Bool(_)) => ColumnType::Bool,
                    Some(ScalarValue::Json(_)) => ColumnType::Variant,
                    _ => ColumnType::Utf8,
                };
                FieldSchema {
                    field_id: (i + 1) as i32,
                    name: c.clone(),
                    data_type: dt,
                    nullable: true,
                }
            })
            .collect();

        // 2. Fixed-point iteration (with 256-iteration cycle guard).
        let run_id = Uuid::new_v4().simple().to_string();
        let work_tbl = format!("_rec_w_{}", &run_id[..8]);
        let out_tbl = format!("_rec_o_{}", &run_id[..8]);
        let rec_rewritten = replace_table_word(recursive_sql, &cte_name, &work_tbl);

        for _iter in 0..256 {
            if working_rows.is_empty() {
                break;
            }
            self.materialize_temp_table(&work_tbl, &schema, &col_names, &working_rows, branch)
                .await?;
            let step_res =
                Box::pin(self.execute_sql_with_session(&rec_rewritten, branch, session)).await;
            let _ = self.catalog.drop_table(&work_tbl).await;
            let step_batch = step_res?.batch;

            let mut next_working = Vec::new();
            for r in normalize_rows(&step_batch) {
                if is_distinct {
                    let key = serde_json::to_string(&r).unwrap_or_default();
                    if !seen.insert(key) {
                        continue;
                    }
                }
                all_rows.push(r.clone());
                next_working.push(r);
            }
            working_rows = next_working;
        }

        // 3. Materialize converged CTE output and execute outer query against it!
        self.materialize_temp_table(&out_tbl, &schema, &col_names, &all_rows, branch)
            .await?;
        let outer_rewritten = replace_table_word(outer_sql, &cte_name, &out_tbl);
        let final_res =
            Box::pin(self.execute_sql_with_session(&outer_rewritten, branch, session)).await;
        let _ = self.catalog.drop_table(&out_tbl).await;
        Ok(Some(final_res?))
    }

    async fn materialize_temp_table(
        &self,
        table_name: &str,
        schema: &[FieldSchema],
        col_names: &[String],
        rows: &[BTreeMap<String, ScalarValue>],
        branch: &str,
    ) -> Result<()> {
        let _ = self.catalog.drop_table(table_name).await;
        self.catalog
            .create_table(IcebergTableMetadata::new(
                table_name.to_string(),
                schema.to_vec(),
            ))
            .await?;
        if !rows.is_empty() {
            let meta = self.catalog.get_table(table_name).await?;
            let snap = meta.current_snapshot(branch)?;
            let coerced_rows: Vec<BTreeMap<String, ScalarValue>> = rows
                .iter()
                .map(|r| {
                    let mut nr = BTreeMap::new();
                    for f in schema {
                        let v = r.get(&f.name).cloned().unwrap_or(ScalarValue::Null);
                        let coerced = match (&f.data_type, v) {
                            (ColumnType::Int64, ScalarValue::Float64(fv)) => {
                                ScalarValue::Int64(fv.round() as i64)
                            }
                            (ColumnType::Float64, ScalarValue::Int64(iv)) => {
                                ScalarValue::Float64(iv as f64)
                            }
                            (_, other) => other,
                        };
                        nr.insert(f.name.clone(), coerced);
                    }
                    nr
                })
                .collect();
            let batch = RowBatch::new(col_names.to_vec(), coerced_rows);
            let path = format!("{table_name}/data/rec-{}.parquet", Uuid::new_v4());
            let entry = self.store.write_data_file(&path, schema, &batch).await?;
            self.catalog
                .commit_table(TableCommitProposal {
                    table_name: table_name.to_string(),
                    branch: branch.to_string(),
                    expected_snapshot_id: snap.snapshot_id,
                    added_files: vec![entry],
                    removed_files: vec![],
                    is_append_only: true,
                })
                .await?;
        }
        Ok(())
    }

    /// Zero-read streaming CDC upsert/delete using Apache Iceberg v3 Equality Delete Parquet files (Wave 31).
    /// Never scans or rewrites existing Parquet data files — writes only the deleted key set + optional
    /// new upserted data file and commits both atomically at the next snapshot sequence number!
    pub async fn ingest_cdc_equality_deletes(
        &self,
        table_name: &str,
        branch: &str,
        key_col: &str,
        delete_keys: Vec<ScalarValue>,
        mut upsert_rows: RowBatch,
    ) -> Result<u64> {
        let meta = self.catalog.get_table(table_name).await?;
        let eq_path = format!("{table_name}/data/eq-delete-{}.parquet", Uuid::new_v4());
        let eq_entry = self
            .store
            .write_equality_delete_file(&eq_path, key_col, &delete_keys)
            .await?;
        let upserted_files = if upsert_rows.num_rows() > 0 {
            enforce_table_schema(&meta, &mut upsert_rows)?;
            self.write_partitioned_data_files(&meta, "cdc-upsert", &upsert_rows)
                .await?
        } else {
            vec![]
        };
        let new_snap = self
            .catalog
            .commit_equality_delete(table_name, branch, eq_entry, upserted_files)
            .await?;
        let updated = self.catalog.get_table(table_name).await?;
        self.store.write_iceberg_metadata(&updated, branch).await?;
        Ok(new_snap)
    }

    async fn exec_analyze_table(
        &self,
        table_name: String,
        branch: &str,
        session: &SessionContext,
    ) -> Result<QueryExecutionResult> {
        let meta = self.catalog.get_table(&table_name).await?;
        let snap = meta.current_snapshot(branch)?;
        let mut distinct_sets: HashMap<String, std::collections::HashSet<String>> = HashMap::new();
        let mut null_counts: HashMap<String, u64> = HashMap::new();
        let mut min_vals: HashMap<String, ScalarValue> = HashMap::new();
        let mut max_vals: HashMap<String, ScalarValue> = HashMap::new();
        let mut total_rows = 0u64;
        for f in &meta.schema {
            distinct_sets.insert(f.name.clone(), std::collections::HashSet::new());
            null_counts.insert(f.name.clone(), 0);
        }
        for df in &snap.data_files {
            let fb = self
                .store
                .read_data_file_with_aliases_and_dv(
                    &df.file_path,
                    df.dv_path.as_deref(),
                    &meta.schema,
                    &meta.column_aliases,
                    None,
                    None,
                )
                .await?;
            for row in &fb.rows {
                total_rows += 1;
                for f in &meta.schema {
                    match row.get(&f.name) {
                        None | Some(ScalarValue::Null) => {
                            *null_counts.entry(f.name.clone()).or_default() += 1;
                        }
                        Some(val) => {
                            let s = val.to_display_string();
                            if let Some(set) = distinct_sets.get_mut(&f.name)
                                && set.len() < 100_000
                            {
                                set.insert(s);
                            }
                            min_vals
                                .entry(f.name.clone())
                                .and_modify(|cur| {
                                    let is_less = match (val.as_f64(), cur.as_f64()) {
                                        (Some(a), Some(b)) => a < b,
                                        _ => val.to_display_string() < cur.to_display_string(),
                                    };
                                    if is_less {
                                        *cur = val.clone();
                                    }
                                })
                                .or_insert_with(|| val.clone());
                            max_vals
                                .entry(f.name.clone())
                                .and_modify(|cur| {
                                    let is_greater = match (val.as_f64(), cur.as_f64()) {
                                        (Some(a), Some(b)) => a > b,
                                        _ => val.to_display_string() > cur.to_display_string(),
                                    };
                                    if is_greater {
                                        *cur = val.clone();
                                    }
                                })
                                .or_insert_with(|| val.clone());
                        }
                    }
                }
            }
        }
        let mut col_stats = HashMap::new();
        let mut out_rows = Vec::new();
        for f in &meta.schema {
            let ndv = distinct_sets.get(&f.name).map(|s| s.len() as u64).unwrap_or(0);
            let nc = *null_counts.get(&f.name).unwrap_or(&0);
            let mn = min_vals.get(&f.name).map(|v| v.to_display_string());
            let mx = max_vals.get(&f.name).map(|v| v.to_display_string());
            col_stats.insert(
                f.name.clone(),
                rustlakedb_catalog::ColumnStats {
                    ndv,
                    null_count: nc,
                    min_value: mn.clone(),
                    max_value: mx.clone(),
                    total_rows,
                },
            );
            out_rows.push(BTreeMap::from([
                ("column_name".into(), ScalarValue::Utf8(f.name.clone())),
                ("ndv".into(), ScalarValue::Int64(ndv as i64)),
                ("null_count".into(), ScalarValue::Int64(nc as i64)),
                (
                    "min_value".into(),
                    mn.map(ScalarValue::Utf8).unwrap_or(ScalarValue::Null),
                ),
                (
                    "max_value".into(),
                    mx.map(ScalarValue::Utf8).unwrap_or(ScalarValue::Null),
                ),
                ("total_rows".into(), ScalarValue::Int64(total_rows as i64)),
            ]));
        }
        self.catalog.set_column_stats(&table_name, col_stats).await?;
        let updated = self.catalog.get_table(&table_name).await?;
        self.store.write_iceberg_metadata(&updated, branch).await?;
        self.governance
            .record_audit(&session.user, "ANALYZE TABLE", &table_name, "OK");
        Ok(QueryExecutionResult {
            command_tag: format!("ANALYZE {table_name} ({total_rows} rows)"),
            dag: None,
            batch: RowBatch::new(
                vec![
                    "column_name".into(),
                    "ndv".into(),
                    "null_count".into(),
                    "min_value".into(),
                    "max_value".into(),
                    "total_rows".into(),
                ],
                out_rows,
            ),
            stats: QueryExecutionStats::default(),
        })
    }

    async fn exec_copy_to(
        &self,
        query_sql: String,
        target_path: String,
        format: CopyFormat,
        branch: &str,
        session: &SessionContext,
    ) -> Result<QueryExecutionResult> {
        let res = Box::pin(self.execute_sql_inner(&query_sql, branch, session)).await?;
        let row_count = res.batch.num_rows();
        let payload: Vec<u8> = match format {
            CopyFormat::Csv => {
                let mut out = String::new();
                out.push_str(&res.batch.columns.join(","));
                out.push('\n');
                for r in &res.batch.rows {
                    let vals: Vec<String> = res
                        .batch
                        .columns
                        .iter()
                        .map(|c| {
                            r.get(c)
                                .map(|v| v.to_display_string())
                                .unwrap_or_default()
                        })
                        .collect();
                    out.push_str(&vals.join(","));
                    out.push('\n');
                }
                out.into_bytes()
            }
            CopyFormat::Json => {
                let mut out = String::new();
                for r in &res.batch.rows {
                    let mut obj = serde_json::Map::new();
                    for c in &res.batch.columns {
                        let jv = match r.get(c) {
                            Some(ScalarValue::Int64(v)) => serde_json::json!(v),
                            Some(ScalarValue::Float64(v)) => serde_json::json!(v),
                            Some(ScalarValue::Bool(v)) => serde_json::json!(v),
                            Some(ScalarValue::Utf8(v)) => serde_json::json!(v),
                            Some(ScalarValue::Json(v)) => v.clone(),
                            None | Some(ScalarValue::Null) => serde_json::Value::Null,
                            Some(other) => serde_json::json!(other.to_display_string()),
                        };
                        obj.insert(c.clone(), jv);
                    }
                    out.push_str(&serde_json::Value::Object(obj).to_string());
                    out.push('\n');
                }
                out.into_bytes()
            }
            CopyFormat::Parquet => {
                let tmp_dir = std::env::temp_dir().join(format!("rldb-copyto-{}", Uuid::new_v4()));
                let tmp_store = IcebergObjectStore::local_fs(&tmp_dir)?;
                let inferred_schema: Vec<FieldSchema> = res
                    .batch
                    .columns
                    .iter()
                    .enumerate()
                    .map(|(idx, col)| {
                        let dt = res
                            .batch
                            .rows
                            .iter()
                            .find_map(|r| match r.get(col) {
                                Some(ScalarValue::Int64(_)) => Some(ColumnType::Int64),
                                Some(ScalarValue::Float64(_)) => Some(ColumnType::Float64),
                                Some(ScalarValue::Bool(_)) => Some(ColumnType::Bool),
                                Some(ScalarValue::Date(_)) => Some(ColumnType::Date),
                                Some(ScalarValue::Decimal(_, scale)) => Some(ColumnType::Decimal {
                                    precision: 18,
                                    scale: *scale,
                                }),
                                Some(ScalarValue::Json(_)) => Some(ColumnType::Variant),
                                Some(ScalarValue::Utf8(_)) => Some(ColumnType::Utf8),
                                _ => None,
                            })
                            .unwrap_or(ColumnType::Utf8);
                        FieldSchema {
                            field_id: (idx + 1) as i32,
                            name: col.clone(),
                            data_type: dt,
                            nullable: true,
                        }
                    })
                    .collect();
                let _ = tmp_store
                    .write_data_file("out.parquet", &inferred_schema, &res.batch)
                    .await?;
                let bytes = std::fs::read(tmp_dir.join("out.parquet")).map_err(|e| {
                    RustLakeError::Execution(format!("COPY TO parquet read tmp: {e}"))
                })?;
                let _ = std::fs::remove_dir_all(&tmp_dir);
                bytes
            }
        };
        if target_path.starts_with("s3://")
            || target_path.starts_with("gs://")
            || target_path.starts_with("az://")
        {
            let (scheme_bucket, obj_key) = split_cloud_uri(&target_path)?;
            let cloud_store = IcebergObjectStore::from_uri(&scheme_bucket)?;
            cloud_store.put_raw_bytes(&obj_key, payload).await?;
        } else {
            let clean = target_path.strip_prefix("file://").unwrap_or(&target_path);
            if let Some(parent) = std::path::Path::new(clean).parent()
                && !parent.as_os_str().is_empty()
            {
                std::fs::create_dir_all(parent)?;
            }
            std::fs::write(clean, &payload)
                .map_err(|e| RustLakeError::Execution(format!("COPY TO write '{clean}': {e}")))?;
        }
        if let Some(src) = extract_primary_from_table(&query_sql) {
            self.governance
                .record_lineage(&src, &target_path, "COPY TO", &session.user);
        }
        self.governance
            .record_audit(&session.user, "COPY TO", &target_path, "OK");
        Ok(QueryExecutionResult {
            command_tag: format!("COPY {row_count}"),
            dag: None,
            batch: RowBatch::default(),
            stats: QueryExecutionStats::default(),
        })
    }
}

/// Splits `s3://bucket/path/to/file.parquet` -> `("s3://bucket", "path/to/file.parquet")`.
fn split_cloud_uri(uri: &str) -> Result<(String, String)> {
    let scheme_end = uri
        .find("://")
        .ok_or_else(|| RustLakeError::Execution(format!("invalid cloud URI: '{uri}'")))?;
    let rest = &uri[scheme_end + 3..];
    let (bucket, key) = rest.split_once('/').ok_or_else(|| {
        RustLakeError::Execution(format!("cloud URI missing object key path: '{uri}'"))
    })?;
    Ok((format!("{}{bucket}", &uri[..scheme_end + 3]), key.to_string()))
}

/// Parses a SQL `DEFAULT` literal string according to the target Iceberg column type (Wave 24).
fn parse_default_scalar(raw: &str, dt: &ColumnType) -> ScalarValue {
    let clean = raw.trim().trim_matches('\'').trim_matches('"');
    if clean.eq_ignore_ascii_case("NULL") {
        return ScalarValue::Null;
    }
    match dt {
        ColumnType::Int64 => clean
            .parse::<i64>()
            .map(ScalarValue::Int64)
            .unwrap_or(ScalarValue::Null),
        ColumnType::Float64 => clean
            .parse::<f64>()
            .map(ScalarValue::Float64)
            .unwrap_or(ScalarValue::Null),
        ColumnType::Bool => ScalarValue::Bool(
            clean.eq_ignore_ascii_case("true") || clean == "1" || clean.eq_ignore_ascii_case("t"),
        ),
        ColumnType::Date => rustlakedb_protocol::parse_iso_date_days(clean)
            .map(ScalarValue::Date)
            .unwrap_or_else(|| ScalarValue::Utf8(clean.to_string())),
        _ => ScalarValue::Utf8(clean.to_string()),
    }
}

/// Evaluates a simple SQL `CHECK (...)` constraint expression against a single row (Wave 24).
fn eval_check_constraint(row: &BTreeMap<String, ScalarValue>, expr_str: &str) -> bool {
    let trimmed = expr_str.trim().trim_start_matches('(').trim_end_matches(')').trim();
    // Handle top-level AND
    let upper = trimmed.to_uppercase();
    if let Some(pos) = upper.find(" AND ") {
        return eval_check_constraint(row, &trimmed[..pos])
            && eval_check_constraint(row, &trimmed[pos + 5..]);
    }
    if let Some(pos) = upper.find(" OR ") {
        return eval_check_constraint(row, &trimmed[..pos])
            || eval_check_constraint(row, &trimmed[pos + 4..]);
    }
    if let Some(pos) = upper.find(" IN ") {
        let col = trimmed[..pos].trim().trim_matches('"');
        let rhs = trimmed[pos + 4..].trim().trim_start_matches('(').trim_end_matches(')');
        let Some(val) = row.get(col) else {
            return true;
        };
        if matches!(val, ScalarValue::Null) {
            return true;
        }
        let val_s = val.to_display_string();
        return rhs
            .split(',')
            .any(|item| item.trim().trim_matches('\'').trim_matches('"') == val_s);
    }
    for (op, kind) in [
        (">=", "ge"),
        ("<=", "le"),
        ("!=", "ne"),
        ("<>", "ne"),
        (">", "gt"),
        ("<", "lt"),
        ("=", "eq"),
    ] {
        if let Some((lhs, rhs)) = trimmed.split_once(op) {
            let col = lhs.trim().trim_matches('"');
            let rhs_clean = rhs.trim().trim_matches('\'').trim_matches('"');
            let Some(val) = row.get(col) else {
                return true;
            };
            if matches!(val, ScalarValue::Null) {
                return true;
            }
            if let Some(lv) = val.as_f64()
                && let Ok(rv) = rhs_clean.parse::<f64>()
            {
                return match kind {
                    "ge" => lv >= rv,
                    "le" => lv <= rv,
                    "ne" => (lv - rv).abs() > f64::EPSILON,
                    "gt" => lv > rv,
                    "lt" => lv < rv,
                    "eq" => (lv - rv).abs() <= f64::EPSILON,
                    _ => true,
                };
            }
            let ls = val.to_display_string();
            return match kind {
                "ge" => ls.as_str() >= rhs_clean,
                "le" => ls.as_str() <= rhs_clean,
                "ne" => ls != rhs_clean,
                "gt" => ls.as_str() > rhs_clean,
                "lt" => ls.as_str() < rhs_clean,
                "eq" => ls == rhs_clean,
                _ => true,
            };
        }
    }
    true
}

/// Strict write-time Schema Enforcement: applies column `DEFAULT` values, rejects unknown columns,
/// enforces `NOT NULL` (`23502`), and validates all `CHECK (...)` constraints (`23514`) (Wave 24).
fn enforce_table_schema(meta: &IcebergTableMetadata, batch: &mut RowBatch) -> Result<()> {
    let valid_cols: std::collections::HashSet<&str> =
        meta.schema.iter().map(|f| f.name.as_str()).collect();
    for row in &mut batch.rows {
        for k in row.keys() {
            if !k.starts_with("__shred_") && !valid_cols.contains(k.as_str()) {
                return Err(RustLakeError::Execution(format!(
                    "schema enforcement error: unknown column '{k}' for table '{}'",
                    meta.table_name
                )));
            }
        }
        for field in &meta.schema {
            let missing_or_null = matches!(row.get(&field.name), None | Some(ScalarValue::Null));
            if missing_or_null
                && let Some(def_raw) = meta.column_defaults.get(&field.name)
            {
                let def_val = parse_default_scalar(def_raw, &field.data_type);
                row.insert(field.name.clone(), def_val);
            }
            if !field.nullable && matches!(row.get(&field.name), None | Some(ScalarValue::Null)) {
                return Err(RustLakeError::Execution(format!(
                    "23502: null value in column '{}' violates NOT NULL constraint on '{}'",
                    field.name, meta.table_name
                )));
            }
        }
        for check in &meta.check_constraints {
            if !eval_check_constraint(row, check) {
                return Err(RustLakeError::Execution(format!(
                    "23514: new row violates CHECK constraint '{check}' on '{}'",
                    meta.table_name
                )));
            }
        }
    }
    for field in &meta.schema {
        if !batch.columns.contains(&field.name) {
            batch.columns.push(field.name.clone());
        }
    }
    Ok(())
}

fn rewrite_virtual_views_sql(trimmed: &str, ctes: &[String]) -> String {
    let cte_list = ctes.join(", ");
    let upper = trimmed.to_uppercase();
    if upper.starts_with("EXPLAIN ") {
        let after_explain = trimmed["EXPLAIN".len()..].trim_start();
        let (prefix, body) = if after_explain.starts_with('(') {
            if let Some(close_rel) = after_explain.find(')') {
                let opts = &after_explain[..=close_rel];
                let rest = after_explain[close_rel + 1..].trim_start();
                (format!("EXPLAIN {opts}"), rest)
            } else {
                ("EXPLAIN".to_string(), after_explain)
            }
        } else if after_explain.to_uppercase().starts_with("ANALYZE ") {
            (
                "EXPLAIN ANALYZE".to_string(),
                after_explain["ANALYZE ".len()..].trim_start(),
            )
        } else {
            ("EXPLAIN".to_string(), after_explain)
        };
        format!("{prefix} WITH {cte_list} {body}")
    } else {
        format!("WITH {cte_list} {trimmed}")
    }
}

/// Extracts a sortable `(numeric_ts, string_ts)` key for point-in-time `ASOF JOIN` comparisons (Wave 42).
fn scalar_asof_ts(v: Option<&ScalarValue>) -> (f64, String) {
    match v {
        Some(ScalarValue::Int64(i)) => (*i as f64, i.to_string()),
        Some(ScalarValue::Float64(f)) => (*f, f.to_string()),
        Some(ScalarValue::Date(d)) => (*d as f64, rustlakedb_protocol::format_iso_date_days(*d)),
        Some(ScalarValue::Utf8(s)) => {
            if let Ok(n) = s.parse::<f64>() {
                (n, s.clone())
            } else {
                (f64::NAN, s.clone())
            }
        }
        Some(other) => (
            other.as_f64().unwrap_or(f64::NAN),
            other.to_pg_text().unwrap_or_default(),
        ),
        None => (f64::NEG_INFINITY, String::new()),
    }
}

#[cfg(test)]
mod view_rewrite_tests {
    use super::rewrite_virtual_views_sql;

    #[test]
    fn rewrites_explain_format_json_and_analyze_over_views() {
        let ctes = vec!["v_exec AS (SELECT region, COUNT(*) AS cnt FROM kpi GROUP BY region)".to_string()];
        assert_eq!(
            rewrite_virtual_views_sql("EXPLAIN (FORMAT JSON) SELECT region, cnt FROM v_exec", &ctes),
            "EXPLAIN (FORMAT JSON) WITH v_exec AS (SELECT region, COUNT(*) AS cnt FROM kpi GROUP BY region) SELECT region, cnt FROM v_exec"
        );
        assert_eq!(
            rewrite_virtual_views_sql("EXPLAIN ANALYZE SELECT * FROM v_exec", &ctes),
            "EXPLAIN ANALYZE WITH v_exec AS (SELECT region, COUNT(*) AS cnt FROM kpi GROUP BY region) SELECT * FROM v_exec"
        );
        assert_eq!(
            rewrite_virtual_views_sql("EXPLAIN SELECT * FROM v_exec", &ctes),
            "EXPLAIN WITH v_exec AS (SELECT region, COUNT(*) AS cnt FROM kpi GROUP BY region) SELECT * FROM v_exec"
        );
        assert_eq!(
            rewrite_virtual_views_sql("SELECT * FROM v_exec", &ctes),
            "WITH v_exec AS (SELECT region, COUNT(*) AS cnt FROM kpi GROUP BY region) SELECT * FROM v_exec"
        );
    }
}
