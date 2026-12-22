# `models/` — bundled embedding-model resources (R4, Q-R4-08(a))

This directory is the `bundle.resources` entry `"models"` in
`tauri.conf.json`. It is a **packaging input, not a model store**:
the repository holds no model files here on purpose.

## Why this file exists

`tauri-build` runs the `bundle.resources` check in `build.rs`,
so a missing `models/` path fails plain `cargo build` /
`cargo check` / `cargo test` too — not only `cargo tauri build`
(`ResourcePathNotFound`; verified against tauri-utils 2.10.2,
the pinned version). An existing but empty directory is
silently skipped. This placeholder keeps the directory present
in every checkout so builds always pass; a build without the
model files simply ships without them, and first run then
warns and stays FTS-only. The placeholder itself is never
copied into the model cache (the first-run copy only ever
copies the three known model files by name).

## Packaging prerequisite (before `cargo tauri build`)

Place the three files of the `BAAI/bge-small-zh-v1.5` snapshot
into the hf-hub layout below (same layout the gateway's
embedder reads):

```
models/
  README.md                         <- this file (keep it)
  models--BAAI--bge-small-zh-v1.5/
    snapshots/
      7999e1d3359715c523056ef9478215996d62a620/
        config.json         776 B        sha256 3853a7979202c348751b753e36f579c41d8da7d36af617d3d907e1fc9b441f2a
        tokenizer.json      439,125 B    sha256 48cea5d44424912a6fd1ea647bf4fe50b55ab8b1e5879c3275f80e339e8fae26
        model.safetensors   95,827,648 B sha256 354763b9b1357bc9c44f62c6be2276321081ed2567773608c0d0785b61d5a026
```

Source of the files: the R3 probe cache
`~/workspace/r3-probe-scratch/probe-c/fastembed-cache/`
(same three files, same snapshot sha), or a Hugging Face
download of `BAAI/bge-small-zh-v1.5` at that snapshot. Do NOT
commit the 96 MB model files to the repository — snapshot
pushes cannot express binary content.

At first run the shell copies this snapshot to
`<app_data_dir>/models/...` (or `$BU2AGENT_MODEL_CACHE_DIR`)
and verifies the sha256 hashes above; any failure only logs
a warning and search stays FTS-only (see
`src/model_bundle.rs`).
