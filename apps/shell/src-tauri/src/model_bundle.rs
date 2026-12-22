//! R4 Q-R4-08(a): first-run copy of the bundled embedding
//! model into the model cache.
//!
//! The model (`BAAI/bge-small-zh-v1.5`, ~96 MB) ships inside
//! the `.app` as a bundled resource and is copied on first
//! run to the model cache dir, so the gateway's embedder
//! finds it without any download. The copy never blocks
//! startup and never downloads: any failure (no bundled
//! snapshot, copy error, hash mismatch) only logs a warning
//! and the gateway stays FTS-only.
//!
//! Layouts (both are the hf-hub layout the embedder reads,
//! see `crates/bu2-storage-graph/src/sqlite_store/embedder.rs`):
//!
//! * Bundled source:
//!   `<resource_dir>/models/models--BAAI--bge-small-zh-v1.5/snapshots/<sha>/`
//!   — `bundle.resources` in `tauri.conf.json` points at the
//!   `models/` directory under `src-tauri/`.
//! * Cache destination:
//!   `<cache_dir>/models--BAAI--bge-small-zh-v1.5/snapshots/<sha>/`
//!   where `<cache_dir>` is `$BU2AGENT_MODEL_CACHE_DIR` when
//!   set (non-empty), else `<app_data_dir>/models` — the exact
//!   resolution the embedder uses, so the copy lands where the
//!   gateway looks.
//!
//! PACKAGING PREREQUISITE (not in the repo): the repository
//! holds no model files — the 96 MB snapshot cannot be
//! committed (snapshot pushes cannot express binary content).
//! Before `cargo tauri build`, the packaging step must place
//! the three files into `apps/shell/src-tauri/models/` in the
//! hf-hub layout above. Source: the R3 probe cache
//! `~/workspace/r3-probe-scratch/probe-c/fastembed-cache/`
//! (same three files), or a Hugging Face download. See
//! `apps/shell/src-tauri/models/README.md`.
//!
//! BUILD-TIME CONSEQUENCE, verified against the pinned
//! bundler source (tauri-utils 2.10.2, the version in this
//! crate's `Cargo.lock`): a `bundle.resources` entry whose
//! path does not exist fails the build — `ResourcePathNotFound`
//! for a missing path, `GlobPathNotFound` for a glob matching
//! nothing — and `tauri-build` runs that check in `build.rs`,
//! so it fails plain `cargo build`/`cargo check`/`cargo test`
//! too, not only `cargo tauri build`. An existing but empty
//! `models/` directory is silently skipped (no error, no
//! files bundled). That is why the repo keeps a placeholder
//! `models/README.md`: the directory always exists, builds
//! always pass, and a build without the model files simply
//! ships without them (first run then warns and stays
//! FTS-only). The copy below only ever copies the three
//! known model files by name, so the placeholder itself is
//! never copied into the cache.

use std::fs;
use std::io::{self, Read};
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};
use tauri::{AppHandle, Manager};

use crate::gateway_home;

/// hf-hub repo directory for the model (mirrors
/// `embedder.rs::EMBEDDING_MODEL_REPO_DIR`).
pub const MODEL_REPO_DIR: &str = "models--BAAI--bge-small-zh-v1.5";

/// Pinned snapshot sha (HF `main`, verified in R3 probe C).
pub const MODEL_SNAPSHOT_SHA: &str = "7999e1d3359715c523056ef9478215996d62a620";

/// The three files of a snapshot: (file name, byte size,
/// full sha256). The sha256 values were computed locally
/// (`sha256sum`) from the R3 probe-C cache files and their
/// prefixes match `hidden_files/r3-verification.md`
/// (config `3853a797…441f2a`, tokenizer `48cea5d4…fae26`,
/// safetensors `354763b9…5a026`); nothing here is guessed.
pub const MODEL_FILES: [(&str, u64, &str); 3] = [
    (
        "config.json",
        776,
        "3853a7979202c348751b753e36f579c41d8da7d36af617d3d907e1fc9b441f2a",
    ),
    (
        "tokenizer.json",
        439_125,
        "48cea5d44424912a6fd1ea647bf4fe50b55ab8b1e5879c3275f80e339e8fae26",
    ),
    (
        "model.safetensors",
        95_827_648,
        "354763b9b1357bc9c44f62c6be2276321081ed2567773608c0d0785b61d5a026",
    ),
];

/// Resolve the model cache directory, mirroring
/// `embedder.rs::resolve_model_cache_dir`: the
/// `BU2AGENT_MODEL_CACHE_DIR` override wins when set and
/// non-empty, else `<app_data_dir>/models`.
pub fn resolve_model_cache_dir() -> PathBuf {
    if let Ok(dir) = std::env::var("BU2AGENT_MODEL_CACHE_DIR") {
        if !dir.trim().is_empty() {
            return PathBuf::from(dir);
        }
    }
    gateway_home::app_data_dir().join("models")
}

/// The snapshot directory inside a cache dir.
fn snapshot_dir(cache_dir: &Path) -> PathBuf {
    cache_dir
        .join(MODEL_REPO_DIR)
        .join("snapshots")
        .join(MODEL_SNAPSHOT_SHA)
}

fn sha256_file(path: &Path) -> io::Result<String> {
    let mut file = fs::File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 8192];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(format!("{:x}", hasher.finalize()))
}

/// Whether `dir` holds all three model files with the exact
/// expected sizes and sha256 hashes.
fn verify_snapshot(dir: &Path) -> bool {
    MODEL_FILES.iter().all(|(name, size, sha)| {
        let path = dir.join(name);
        let Ok(meta) = fs::metadata(&path) else {
            return false;
        };
        if meta.len() != *size {
            return false;
        }
        match sha256_file(&path) {
            Ok(actual) => actual == *sha,
            Err(_) => false,
        }
    })
}

/// Copy the three known model files from the bundled snapshot
/// `src` to the cache snapshot `dest`. Only the three files
/// by name are copied (a packaging placeholder such as
/// `models/README.md` is never copied).
fn copy_snapshot(src: &Path, dest: &Path) -> io::Result<()> {
    fs::create_dir_all(dest)?;
    for (name, _, _) in MODEL_FILES {
        fs::copy(src.join(name), dest.join(name))?;
    }
    Ok(())
}

/// Ensure the bundled model snapshot is in the model cache.
/// Called once at startup, before the gateway is started, so
/// the gateway's embedder finds the model on first run.
///
/// Never panics, never blocks startup, never downloads: every
/// failure path logs a warning to stderr and leaves search
/// in FTS-only mode.
pub fn ensure_model_bundle(app: &AppHandle) {
    let cache_dir = resolve_model_cache_dir();
    let dest = snapshot_dir(&cache_dir);
    if verify_snapshot(&dest) {
        return;
    }
    let resource_dir = match app.path().resource_dir() {
        Ok(dir) => dir,
        Err(_) => {
            eprintln!("[model-bundle] cannot resolve resource dir; staying FTS-only");
            return;
        }
    };
    let src = snapshot_dir(&resource_dir.join("models"));
    if !src.is_dir() {
        eprintln!(
            "[model-bundle] bundled model snapshot not found under {}; staying FTS-only \
             (packaging must place the three model files in src-tauri/models/ before `cargo tauri build`)",
            src.display()
        );
        return;
    }
    if let Err(e) = copy_snapshot(&src, &dest) {
        eprintln!("[model-bundle] copy to {} failed: {e}; staying FTS-only", dest.display());
        return;
    }
    if !verify_snapshot(&dest) {
        eprintln!(
            "[model-bundle] sha256 verification FAILED after copy to {}; staying FTS-only",
            dest.display()
        );
        return;
    }
    eprintln!("[model-bundle] model snapshot ready under {}", dest.display());
}
