// SPDX-License-Identifier: Apache-2.0
//! `xtask itf-cache generate` implementation: runs `quint run`/`quint test` with `--out-itf`,
//! writes compact canonical ITF JSON traces, and updates `(qnt_closure_hash, itf_json_hash)`.

use std::{
  collections::BTreeSet,
  env, fs,
  path::{Path, PathBuf},
  process::Command,
};

use serde_json::{json, Value};
use tempfile::TempDir;

use super::{
  domain::{
    compute_qnt_closure_hash, compute_sha256_hex, validate_entry_schema, Manifest, ManifestEntry, TraceKind,
    BUNDLE_FORMAT_V1,
  },
  qnt_closure::collect_qnt_closure,
  verify::load_manifest,
};

const DEFAULT_SAMPLES: usize = 100;

/// Options for `xtask itf-cache generate`.
pub(crate) struct GenerateOptions {
  pub(crate) root: PathBuf,
  pub(crate) manifest_rel: String,
  pub(crate) targets: Vec<String>,
  pub(crate) all: bool,
  pub(crate) quint_bin: Option<String>,
}

/// Regenerate cached ITF JSON traces for the requested manifest entries or spec paths.
pub(crate) fn run_generate(options: &GenerateOptions) -> Result<(), String> {
  let manifest_path = options.root.join(&options.manifest_rel);
  let mut manifest = load_manifest(&manifest_path)?;
  let selected_ids = resolve_targets(&manifest, &options.targets, options.all, &options.manifest_rel)?;
  let quint_bin = resolve_quint_binary(&options.root, options.quint_bin.as_deref());

  let mut generated_count = 0usize;
  for entry_id in &selected_ids {
    let entry =
      manifest.entries.get(entry_id).ok_or_else(|| format!("entry `{entry_id}` disappeared from manifest"))?.clone();

    let schema_issues = validate_entry_schema(entry_id, &entry, false);
    if !schema_issues.is_empty() {
      let summary = schema_issues.iter().map(ToString::to_string).collect::<Vec<_>>().join("\n");
      return Err(summary);
    }

    let closure = collect_qnt_closure(&options.root, &entry.spec)
      .map_err(|err| format!("collect `.qnt` closure for `{entry_id}` (`{}`): {err:?}", entry.spec))?;
    let qnt_closure_hash = compute_qnt_closure_hash(&closure);

    let (trace_bytes, trace_count) = generate_trace_payload(&options.root, &quint_bin, entry_id, &entry)?;
    let itf_json_hash = compute_sha256_hex(&trace_bytes);

    let out_path = options.root.join(&entry.trace);
    write_atomic(&out_path, &trace_bytes)?;

    let slot =
      manifest.entries.get_mut(entry_id).ok_or_else(|| format!("entry `{entry_id}` disappeared from manifest"))?;
    slot.qnt_closure_hash = qnt_closure_hash.clone();
    slot.itf_json_hash = itf_json_hash.clone();
    generated_count += 1;

    println!(
      "itf-cache generate: {entry_id} -> {} ({trace_count} trace(s), {} bytes, qnt={}.., itf={}..)",
      entry.trace,
      trace_bytes.len(),
      &qnt_closure_hash[..12],
      &itf_json_hash[..12],
    );
  }

  let mut manifest_json =
    serde_json::to_string_pretty(&manifest).map_err(|err| format!("serialize manifest: {err}"))?;
  manifest_json.push('\n');
  write_atomic(&manifest_path, manifest_json.as_bytes())?;
  println!("itf-cache generate: updated {} ({generated_count} entries)", options.manifest_rel);
  Ok(())
}

fn resolve_targets(
  manifest: &Manifest,
  targets: &[String],
  all: bool,
  manifest_rel: &str,
) -> Result<Vec<String>, String> {
  if all {
    return Ok(manifest.entries.keys().cloned().collect());
  }
  if targets.is_empty() {
    return Err("specify `--all` or at least one manifest entry ID or `.qnt` spec path".to_owned());
  }
  let mut selected = BTreeSet::new();
  for target in targets {
    if manifest.entries.contains_key(target) {
      selected.insert(target.clone());
      continue;
    }
    let matching_by_spec: Vec<String> =
      manifest.entries.iter().filter(|(_, entry)| entry.spec == *target).map(|(id, _)| id.clone()).collect();
    if matching_by_spec.is_empty() {
      return Err(format!("target `{target}` matched neither an entry ID nor a `spec` path in `{manifest_rel}`"));
    }
    selected.extend(matching_by_spec);
  }
  Ok(selected.into_iter().collect())
}

fn absolutize_if_path(repo_root: &Path, raw: &str) -> String {
  let path = Path::new(raw);
  if path.is_absolute() || path.components().count() <= 1 {
    return raw.to_owned();
  }
  // Preserve `--root`-relative resolution first (matching `current_dir(repo_root)`), and fall back
  // to the caller's working directory when the relative path only exists under `cwd`.
  let under_root = repo_root.join(path);
  if under_root.is_file() {
    return absolutize_executable_path(&under_root).to_string_lossy().into_owned();
  }
  if let Ok(cwd) = env::current_dir() {
    let under_cwd = cwd.join(path);
    if under_cwd.is_file() {
      return under_cwd.to_string_lossy().into_owned();
    }
  }
  raw.to_owned()
}

fn absolutize_executable_path(path: &Path) -> PathBuf {
  if path.is_absolute() {
    return path.to_path_buf();
  }
  if let Ok(cwd) = env::current_dir() {
    let joined = cwd.join(path);
    if joined.is_file() {
      return joined;
    }
    return fs::canonicalize(path).unwrap_or(joined);
  }
  fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

fn resolve_quint_binary(repo_root: &Path, explicit: Option<&str>) -> String {
  if let Some(bin) = explicit {
    return absolutize_if_path(repo_root, bin);
  }
  if let Ok(env_bin) = env::var("QUINT_BIN") {
    if !env_bin.trim().is_empty() {
      return absolutize_if_path(repo_root, &env_bin);
    }
  }
  let bin_name = if cfg!(windows) { "quint.cmd" } else { "quint" };
  let local_bin = repo_root.join("node_modules/.bin").join(bin_name);
  if local_bin.is_file() {
    return absolutize_executable_path(&local_bin).to_string_lossy().into_owned();
  }
  bin_name.to_owned()
}

fn generate_trace_payload(
  repo_root: &Path,
  quint_bin: &str,
  entry_id: &str,
  entry: &ManifestEntry,
) -> Result<(Vec<u8>, usize), String> {
  let tmpdir = TempDir::with_prefix("fraktor-itf-cache-")
    .map_err(|err| format!("create temporary directory for `{entry_id}`: {err}"))?;

  let mut cmd = Command::new(quint_bin);
  cmd.current_dir(repo_root);
  match entry.kind {
    | TraceKind::Run => {
      let n_traces = entry.max_samples.unwrap_or(DEFAULT_SAMPLES).to_string();
      cmd
        .arg("run")
        .arg(&entry.spec)
        .arg("--max-samples")
        .arg(&n_traces)
        .arg("--n-traces")
        .arg(&n_traces)
        .arg("--out-itf")
        .arg(tmpdir.path().join("run_{seq}.itf.json"))
        .arg("--verbosity")
        .arg("0");
      if entry.mbt {
        cmd.arg("--mbt");
      }
      if let Some(seed) = &entry.seed {
        cmd.arg("--seed").arg(seed);
      }
      if let Some(main) = &entry.main {
        cmd.arg("--main").arg(main);
      }
      if let Some(init) = &entry.init {
        cmd.arg("--init").arg(init);
      }
      if let Some(step) = &entry.step {
        cmd.arg("--step").arg(step);
      }
      if let Some(max_steps) = entry.max_steps {
        cmd.arg("--max-steps").arg(max_steps.to_string());
      }
    },
    | TraceKind::Test => {
      let test_name =
        entry.test.as_deref().ok_or_else(|| format!("entry `{entry_id}` with kind `test` is missing `test` field"))?;
      let n_samples = entry.max_samples.unwrap_or(1).to_string();
      cmd
        .arg("test")
        .arg(&entry.spec)
        .arg("--match")
        .arg(format!("^{test_name}$"))
        .arg("--max-samples")
        .arg(&n_samples)
        .arg("--out-itf")
        .arg(tmpdir.path().join("test_{seq}.itf.json"))
        .arg("--verbosity")
        .arg("0");
      if let Some(seed) = &entry.seed {
        cmd.arg("--seed").arg(seed);
      }
      if let Some(main) = &entry.main {
        cmd.arg("--main").arg(main);
      }
    },
  }

  let output = cmd.output().map_err(|err| format!("spawn `{quint_bin}` for `{entry_id}`: {err}"))?;
  if !output.status.success() {
    let stderr = String::from_utf8_lossy(&output.stderr);
    let stdout = String::from_utf8_lossy(&output.stdout);
    return Err(format!(
      "`{quint_bin}` failed for `{entry_id}` (status {}):\nstderr: {}\nstdout: {}",
      output.status,
      stderr.trim(),
      stdout.trim()
    ));
  }

  let mut trace_files = Vec::new();
  for item in fs::read_dir(tmpdir.path()).map_err(|err| format!("list generated ITF traces for `{entry_id}`: {err}"))? {
    let item = item.map_err(|err| format!("read ITF dir entry for `{entry_id}`: {err}"))?;
    let path = item.path();
    if path.is_file() && path.extension().is_some_and(|ext| ext == "json") {
      trace_files.push(path);
    }
  }
  trace_files.sort_by_key(|path| numeric_file_sort_key(path));

  if trace_files.is_empty() {
    return Err(format!("`{quint_bin}` produced zero ITF JSON trace files for `{entry_id}`"));
  }

  let mut traces = Vec::with_capacity(trace_files.len());
  for path in &trace_files {
    let raw = fs::read_to_string(path).map_err(|err| format!("read {}: {err}", path.display()))?;
    let parsed: Value = serde_json::from_str(&raw).map_err(|err| format!("parse {}: {err}", path.display()))?;
    let states = parsed
      .get("states")
      .and_then(Value::as_array)
      .ok_or_else(|| format!("generated ITF trace {} is missing `states` array", path.display()))?;
    if states.is_empty() {
      return Err(format!("generated ITF trace {} has empty `states` array", path.display()));
    }
    traces.push(parsed);
  }

  let count = traces.len();
  let serialized = if count == 1 {
    let single = traces.into_iter().next().ok_or_else(|| "missing single trace".to_owned())?;
    serde_json::to_string(&single).map_err(|err| format!("serialize ITF trace for `{entry_id}`: {err}"))?
  } else {
    let bundle = json!({
      "format": BUNDLE_FORMAT_V1,
      "traces": traces,
    });
    serde_json::to_string(&bundle).map_err(|err| format!("serialize ITF bundle for `{entry_id}`: {err}"))?
  };
  let mut bytes = serialized.into_bytes();
  bytes.push(b'\n');
  Ok((bytes, count))
}

fn numeric_file_sort_key(path: &Path) -> (usize, String) {
  let name = path.file_name().and_then(|s| s.to_str()).unwrap_or_default().to_owned();
  let digits: String = name.chars().filter(char::is_ascii_digit).collect();
  let seq = digits.parse::<usize>().unwrap_or(usize::MAX);
  (seq, name)
}

fn write_atomic(target: &Path, bytes: &[u8]) -> Result<(), String> {
  if let Some(parent) = target.parent() {
    fs::create_dir_all(parent).map_err(|err| format!("create directory {}: {err}", parent.display()))?;
  }
  let file_name = target
    .file_name()
    .and_then(|s| s.to_str())
    .ok_or_else(|| format!("invalid target filename {}", target.display()))?;
  let staged = target.with_file_name(format!(".{file_name}.{}.tmp", std::process::id()));
  fs::write(&staged, bytes).map_err(|err| format!("write {}: {err}", staged.display()))?;
  if let Err(err) = fs::rename(&staged, target) {
    drop(fs::remove_file(&staged));
    return Err(format!("replace {}: {err}", target.display()));
  }
  Ok(())
}
