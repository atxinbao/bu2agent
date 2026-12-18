//! sqlite_store::embedder — R3 local embedding
//! client (fastembed candle, `bge-small-zh-v1.5`).
//!
//! The model is `BAAI/bge-small-zh-v1.5`, 512
//! dimensions, run by fastembed's candle backend
//! (`bert-text` feature, no ONNX / ort anywhere —
//! Q-R3-01). The embedder never downloads: the
//! model ships with the app package (Q-R3-02 (a)),
//! pre-placed in the hf-hub cache layout under the
//! model cache directory, and
//! `BertTextEmbedding::from_hf` resolves a cache
//! hit to a local path with zero network requests
//! (hf-hub `ApiRepo::get`, `sync.rs:758` — verified
//! against the registry source in probe C).
//!
//! Cache-dir resolution (the Q-R3-02 (a) lock):
//! `BU2AGENT_MODEL_CACHE_DIR` wins when set and
//! non-empty (explicit config, used by tests); else
//! `<app_data_dir>/models` (convention path — the
//! gateway passes its `app_data_dir()`). The
//! directory must contain the hf-hub repo layout
//! `models--BAAI--bge-small-zh-v1.5/snapshots/<sha>/`
//! with `config.json`, `tokenizer.json` and
//! `model.safetensors`. Placing those files there is
//! Mac packaging work (installer / bundle step); it
//! is NOT verified on this VM — only the gateway
//! side (this module) is code, and the packaging
//! side is recorded as unverified in
//! `hidden_files/r3-verification.md`.
//!
//! fastembed reads the cache dir from the process
//! environment only (`pull_from_hf` prefers
//! `HF_HOME`, `get_cache_dir` reads
//! `FASTEMBED_CACHE_DIR`), and `BertTextEmbedding`
//! offers no local-path constructor — so `load`
//! sets both variables to the resolved cache dir
//! before calling `from_hf`. The load happens once
//! per process (the gateway loads it in a background
//! task at startup); nothing else in the process
//! reads either variable, so the one-time set is
//! safe here.
//!
//! hf-hub / C-dependency note (verified against
//! this workspace's tree, not the probe-C scratch
//! crate — the two resolve differently, and the
//! scratch crate's numbers do NOT carry over):
//! fastembed 8.0.0's `bert-text` feature hard-wires
//! the `hf-hub` feature (`dep:hf-hub` +
//! `hf-hub?/ureq` — there is no feature switch to
//! turn it off), and `BertTextEmbedding::from_hf`
//! is the only public constructor (no cache-only
//! entry point), so hf-hub cannot be switched off
//! while using fastembed's `BertTextEmbedding`.
//! But the download code is never exercised on a
//! cache hit, and — contrary to the probe-C
//! scratch crate, where `aws-lc-sys` appeared —
//! **`aws-lc-sys` / `aws-lc-rs` are absent from
//! this workspace's `Cargo.lock` entirely**
//! (`grep -c aws-lc Cargo.lock` = 0; `cargo tree
//! -i aws-lc-sys` = no match). The reason:
//! ureq 3.5.2's `rustls` feature selects
//! `rustls/ring`, not `rustls/aws-lc-rs`
//! (`ureq/Cargo.toml`: `rustls =
//! ["rustls-no-provider", "_ring", ...]`), and
//! rustls is enabled with explicit features
//! (`logging`, `std`, `tls12`) so its default
//! `aws-lc-rs` feature never turns on. The C
//! items in the default-target tree (`cargo tree
//! -i cc`) are `libsqlite3-sys`, `ring` and
//! `zstd-sys` — all three were already in the
//! R2 baseline lock (via rusqlite / reqwest /
//! jieba-rs), so **R3 adds no new C-compiling
//! crate**. `tikv-jemalloc-sys` and `criterion`
//! are new in the lock only (not in the default
//! target tree); `cmake` is absent. Recorded in
//! `hidden_files/r3-verification.md`.

use std::path::{Path, PathBuf};

use candle_core::{Device, DType};
use fastembed::BertTextEmbedding;

/// The embedding model (Q-R3-01 (a)), locked with
/// the 512-dimension vector layer: changing the
/// model means rebuilding `context_chunks_vec`.
pub const EMBEDDING_MODEL: &str = "BAAI/bge-small-zh-v1.5";

/// The embedding dimension (`bge-small-zh-v1.5`
/// hidden size, verified in probe C).
pub const EMBEDDING_DIM: usize = 512;

/// The hf-hub cache directory name for the model
/// repo (`models--<org>--<name>` layout).
pub const EMBEDDING_MODEL_REPO_DIR: &str = "models--BAAI--bge-small-zh-v1.5";

/// The three files a cached snapshot must hold
/// (`config.json` 776 B, `tokenizer.json` 439,125 B,
/// `model.safetensors` 95,827,648 B — probe C
/// measured).
pub const EMBEDDING_MODEL_FILES: [&str; 3] =
    ["config.json", "tokenizer.json", "model.safetensors"];

/// The env var that overrides the model cache dir
/// (explicit config; empty means unset).
pub const MODEL_CACHE_DIR_ENV: &str = "BU2AGENT_MODEL_CACHE_DIR";

/// Resolve the model cache directory: the env
/// override wins, else `<app_data_dir>/models`.
pub fn resolve_model_cache_dir(app_data_dir: &Path) -> PathBuf {
    if let Ok(dir) = std::env::var(MODEL_CACHE_DIR_ENV) {
        if !dir.trim().is_empty() {
            return PathBuf::from(dir);
        }
    }
    app_data_dir.join("models")
}

/// Whether a usable model snapshot is already
/// cached under `cache_dir` (the three model files
/// present in some `snapshots/<sha>/` directory).
/// Pure filesystem check — no model load, no
/// network. A cache miss means the gateway stays
/// FTS-only; it never triggers a download.
pub fn model_is_cached(cache_dir: &Path) -> bool {
    let snapshots = cache_dir
        .join(EMBEDDING_MODEL_REPO_DIR)
        .join("snapshots");
    let Ok(entries) = std::fs::read_dir(&snapshots) else {
        return false;
    };
    entries.flatten().any(|entry| {
        let dir = entry.path();
        EMBEDDING_MODEL_FILES
            .iter()
            .all(|file| dir.join(file).is_file())
    })
}

/// The local embedding client: one loaded
/// `bge-small-zh-v1.5` (candle, CPU, f32).
/// `embed` takes `&self`, so a single `Arc<Embedder>`
/// serves every search and backfill caller.
pub struct Embedder {
    inner: BertTextEmbedding,
}

impl Embedder {
    /// Load the model from the pre-placed cache
    /// under `cache_dir`. Fails (never downloads)
    /// when the snapshot is absent — the caller
    /// degrades to FTS-only. Sets `HF_HOME` and
    /// `FASTEMBED_CACHE_DIR` first (see the module
    /// doc: fastembed reads the cache dir from the
    /// environment only, and `pull_from_hf` prefers
    /// `HF_HOME`).
    pub fn load(cache_dir: &Path) -> Result<Self, String> {
        if !model_is_cached(cache_dir) {
            return Err(format!(
                "embedding model not cached under {} (Q-R3-02 (a): the app package must pre-place it; R3 never downloads)",
                cache_dir.display()
            ));
        }
        // Both variables point at the same dir, so
        // whichever fastembed reads, it lands on the
        // pre-placed cache (a cache hit makes zero
        // network requests).
        std::env::set_var("HF_HOME", cache_dir);
        std::env::set_var("FASTEMBED_CACHE_DIR", cache_dir);
        let inner = BertTextEmbedding::from_hf(EMBEDDING_MODEL, &Device::Cpu, DType::F32, 512)
            .map_err(|e| format!("embedding model load failed: {e}"))?;
        Ok(Self { inner })
    }

    /// Embed texts in order, returning one
    /// normalized 512-dim vector per text. The
    /// batch size is fastembed's default (16);
    /// probe C measured batching as no faster than
    /// warm single texts, so callers do not tune it.
    pub fn embed(&self, texts: &[&str]) -> Result<Vec<Vec<f32>>, String> {
        if texts.is_empty() {
            return Ok(Vec::new());
        }
        let vectors = self
            .inner
            .embed(texts)
            .map_err(|e| format!("embedding failed: {e}"))?;
        for vector in &vectors {
            if vector.len() != EMBEDDING_DIM {
                return Err(format!(
                    "embedding dimension {} != {EMBEDDING_DIM}",
                    vector.len()
                ));
            }
        }
        Ok(vectors)
    }

    /// Embed one text (the query path).
    pub fn embed_one(&self, text: &str) -> Result<Vec<f32>, String> {
        Ok(self
            .embed(std::slice::from_ref(&text))?
            .into_iter()
            .next()
            .expect("embed of one text returns one vector"))
    }
}

/// Encode one 512-dim embedding as a little-endian
/// f32 BLOB (`context_chunks_vec.embedding`, 2,048
/// B/row).
pub fn embedding_to_blob(embedding: &[f32]) -> Vec<u8> {
    let mut blob = Vec::with_capacity(embedding.len() * 4);
    for value in embedding {
        blob.extend_from_slice(&value.to_le_bytes());
    }
    blob
}

/// Decode a BLOB back to an embedding; `None` when
/// the length is not exactly 512 little-endian f32
/// values (a corrupt or wrong-dimension row is
/// skipped, never trusted).
pub fn embedding_from_blob(blob: &[u8]) -> Option<Vec<f32>> {
    if blob.len() != EMBEDDING_DIM * 4 {
        return None;
    }
    Some(
        blob.as_chunks::<4>()
            .0
            .iter()
            .map(|chunk| f32::from_le_bytes(*chunk))
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_model_cache_dir_prefers_env_over_convention() {
        let app_data = Path::new("/tmp/app-data");
        // No env var: the convention path.
        std::env::remove_var(MODEL_CACHE_DIR_ENV);
        assert_eq!(
            resolve_model_cache_dir(app_data),
            PathBuf::from("/tmp/app-data/models")
        );
        // Env var wins; an empty/blank value does not.
        std::env::set_var(MODEL_CACHE_DIR_ENV, "/tmp/elsewhere");
        assert_eq!(
            resolve_model_cache_dir(app_data),
            PathBuf::from("/tmp/elsewhere")
        );
        std::env::set_var(MODEL_CACHE_DIR_ENV, "   ");
        assert_eq!(
            resolve_model_cache_dir(app_data),
            PathBuf::from("/tmp/app-data/models")
        );
        std::env::remove_var(MODEL_CACHE_DIR_ENV);
    }

    #[test]
    fn model_is_cached_needs_all_three_files_in_one_snapshot() {
        let dir = std::env::temp_dir()
            .join(format!("mock-embedder-cache-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        assert!(!model_is_cached(&dir));
        let snapshot = dir
            .join(EMBEDDING_MODEL_REPO_DIR)
            .join("snapshots")
            .join("deadbeef");
        std::fs::create_dir_all(&snapshot).expect("create snapshot dir");
        // Two of three files: still not cached.
        std::fs::write(snapshot.join("config.json"), "{}").expect("write");
        std::fs::write(snapshot.join("tokenizer.json"), "{}").expect("write");
        assert!(!model_is_cached(&dir));
        std::fs::write(snapshot.join("model.safetensors"), "x").expect("write");
        assert!(model_is_cached(&dir));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn embedding_blob_roundtrips_little_endian_f32() {
        // Values chosen so the byte order is visible:
        // 1.0 is 00 00 80 3f little-endian, -2.0 is
        // 00 00 00 c0; a big-endian mistake would flip
        // both. Expected bytes computed by hand, not
        // by re-running the encoder.
        let mut embedding = vec![0.0f32; EMBEDDING_DIM];
        embedding[0] = 1.0;
        embedding[1] = -2.0;
        embedding[2] = 0.5;
        let blob = embedding_to_blob(&embedding);
        assert_eq!(blob.len(), EMBEDDING_DIM * 4);
        assert_eq!(&blob[0..4], &[0x00, 0x00, 0x80, 0x3f]);
        assert_eq!(&blob[4..8], &[0x00, 0x00, 0x00, 0xc0]);
        assert_eq!(&blob[8..12], &[0x00, 0x00, 0x00, 0x3f]);
        assert_eq!(embedding_from_blob(&blob).expect("roundtrip"), embedding);
        // Wrong lengths are rejected, never trusted.
        assert!(embedding_from_blob(&blob[..100]).is_none());
        assert!(embedding_from_blob(&[]).is_none());
    }

    /// Spike gate (b): the candle model loads in
    /// this process from the pre-placed probe-C
    /// cache and embeds once end to end — no
    /// download. The cache path comes from
    /// `BU2AGENT_TEST_MODEL_CACHE_DIR` (the probe-C
    /// cache on this VM); without it the test
    /// skips — R3 never downloads a model in a
    /// test, and a machine without the pre-placed
    /// cache has nothing to load.
    #[test]
    fn spike_gate_b_candle_loads_cached_model_and_embeds_once() {
        let Ok(cache_dir) = std::env::var("BU2AGENT_TEST_MODEL_CACHE_DIR") else {
            eprintln!(
                "SKIP spike gate (b): BU2AGENT_TEST_MODEL_CACHE_DIR is not set (no pre-placed model cache on this machine)"
            );
            return;
        };
        let cache_dir = PathBuf::from(cache_dir);
        assert!(
            model_is_cached(&cache_dir),
            "test cache dir must hold the model snapshot: {}",
            cache_dir.display()
        );
        let embedder = Embedder::load(&cache_dir).expect("load cached model");
        // The first probe text; its first two vector
        // values are pinned to probe C Run C
        // (r3-probe-c-rerun.log: first vector
        // [0.022587515, -0.025290316, ...]) — model
        // determinism, read from the probe log, not
        // from this code's output.
        let vectors = embedder
            .embed(&["明天下午三点前把季度复盘发给张总"])
            .expect("embed once");
        assert_eq!(vectors.len(), 1);
        assert_eq!(vectors[0].len(), EMBEDDING_DIM);
        let norm: f32 = vectors[0].iter().map(|x| x * x).sum::<f32>().sqrt();
        assert!((norm - 1.0).abs() < 1e-5, "norm {norm}");
        assert!(
            (vectors[0][0] - 0.022587515).abs() < 1e-6,
            "first value {} != probe-C 0.022587515",
            vectors[0][0]
        );
        assert!(
            (vectors[0][1] - (-0.025290316)).abs() < 1e-6,
            "second value {} != probe-C -0.025290316",
            vectors[0][1]
        );
    }

    #[test]
    fn load_fails_without_downloading_when_cache_is_absent() {
        let dir = std::env::temp_dir()
            .join(format!("mock-embedder-empty-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create dir");
        // No snapshot: load refuses instead of
        // reaching for the network (a download
        // attempt on this VM would fail with
        // UnknownIssuer; the refusal happens before
        // fastembed is even called).
        match Embedder::load(&dir) {
            Ok(_) => panic!("load must fail without a cache"),
            Err(err) => assert!(err.contains("not cached"), "{err}"),
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Backfill batch-size measurement (not a
    /// pass/fail timing assertion — the numbers are
    /// read off the log to set
    /// `VECTOR_BACKFILL_BATCH_SIZE`). Embeds the
    /// same realistic chunk texts at batch sizes 1 /
    /// 16 / 32 / 64 / 128 with the real model and
    /// prints ms/text per size; asserts only that
    /// every output is 512-dim and normalized.
    /// Skips without `BU2AGENT_TEST_MODEL_CACHE_DIR`
    /// (same rule as spike gate (b)).
    #[test]
    fn measure_backfill_batch_throughput() {
        let Ok(cache_dir) = std::env::var("BU2AGENT_TEST_MODEL_CACHE_DIR") else {
            eprintln!(
                "SKIP batch measurement: BU2AGENT_TEST_MODEL_CACHE_DIR is not set"
            );
            return;
        };
        let embedder = Embedder::load(Path::new(&cache_dir)).expect("load cached model");
        // Eight realistic chunk texts (mail / note /
        // calendar phrasing), repeated to fill each
        // batch — fastembed holds no per-text cache,
        // so repeats measure the same forward cost.
        let base = [
            "老张昨天说合同要改期到下周三下午",
            "季度复盘要在明天下午三点之前交给张总",
            "记得周五前把发票寄给财务部王会计",
            "今天开会决定下个月发布新版本",
            "项目周会纪要：需求评审通过，进入开发阶段",
            "下周一之前完成产品方案评审并同步给研发",
            "供应商报价单已收到，含税总价十二万八千",
            "客户要求把交付时间提前到本月底之前",
        ];
        // Warm-up (first forward includes one-time
        // setup; it is not part of any size).
        let warm = embedder.embed(&[base[0]]).expect("warmup");
        assert_eq!(warm[0].len(), EMBEDDING_DIM);
        for size in [1usize, 16, 32, 64, 128] {
            let texts: Vec<&str> = (0..size).map(|i| base[i % base.len()]).collect();
            let start = std::time::Instant::now();
            let vectors = embedder.embed(&texts).expect("embed batch");
            let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
            assert_eq!(vectors.len(), size);
            for vector in &vectors {
                assert_eq!(vector.len(), EMBEDDING_DIM);
                let norm: f32 = vector.iter().map(|x| x * x).sum::<f32>().sqrt();
                assert!((norm - 1.0).abs() < 1e-5, "norm {norm}");
            }
            println!(
                "BATCH size={size} total={elapsed_ms:.1}ms per_text={:.2}ms",
                elapsed_ms / size as f64
            );
        }
    }
}
