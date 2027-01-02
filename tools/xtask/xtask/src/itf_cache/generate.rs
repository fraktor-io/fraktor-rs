// SPDX-License-Identifier: Apache-2.0
//! `xtask itf-cache generate` implementation: runs `quint run`/`quint test` with `--out-itf`,
//! writes compact canonical ITF JSON traces, and updates `(qnt_closure_hash, itf_json_hash)` in the
//! manifest files of the generated entries alone.

use std::{
  collections::{BTreeMap, BTreeSet},
  env, fs,
  path::{Path, PathBuf},
  process::Command,
};

use itf_cache_domain::{mutant_generate_verdict, MutantGenerateFacts, MutantGenerateVerdict};
use serde_json::{json, Value};
use tempfile::TempDir;

use super::{
  domain::{
    apply_mutant_edits, compute_qnt_closure_hash, compute_sha256_hex, compute_trace_states_fingerprint,
    is_mutant_entry_id, mutant_match_issue, validate_entry_schema, Manifest, ManifestEntry, MutantEdit, TraceKind,
    VerificationIssue, BUNDLE_FORMAT_V1,
  },
  manifest_dir::{load_manifests, owning_manifest},
  qnt_closure::collect_qnt_closure,
  verify::{load_baseline_fingerprint, load_trace_fingerprint},
};

const DEFAULT_SAMPLES: usize = 100;
/// What `xtask itf-cache` reads from the environment about the bucket. Quint and its packages are
/// not ours, so they never see it (#4205).
const BUCKET_VARIABLES: [&str; 7] = [
  "ITF_CACHE_S3_ENDPOINT",
  "ITF_CACHE_S3_BUCKET",
  "ITF_CACHE_S3_REGION",
  "ITF_CACHE_S3_ACCESS_KEY_ID",
  "ITF_CACHE_S3_SECRET_ACCESS_KEY",
  "ITF_CACHE_S3_RW_ACCESS_KEY_ID",
  "ITF_CACHE_S3_RW_SECRET_ACCESS_KEY",
];

/// Options for `xtask itf-cache generate`.
pub(crate) struct GenerateOptions {
  pub(crate) root:          PathBuf,
  pub(crate) manifests_rel: String,
  pub(crate) targets:       Vec<String>,
  pub(crate) all:           bool,
  pub(crate) quint_bin:     Option<String>,
  pub(crate) skip_mutants:  bool,
  pub(crate) mutant_spec:   Option<PathBuf>,
  pub(crate) mutant_edits:  Option<PathBuf>,
}

struct PlannedGeneration {
  entry_id:         String,
  entry:            ManifestEntry,
  qnt_closure_hash: String,
  staged_closure:   Option<BTreeMap<String, Vec<u8>>>,
}

/// A generated trace that waits outside the cache for the divergence checks.
struct StagedTrace {
  entry:       ManifestEntry,
  staged_path: PathBuf,
  trace_count: usize,
  /// The fingerprint of its states.
  states:      String,
}

enum MutantSource {
  None,
  SpecFile(Vec<u8>),
  Edits(Vec<MutantEdit>),
}

/// Regenerate cached ITF JSON traces for the requested manifest entries or spec paths.
pub(crate) fn run_generate(options: &GenerateOptions) -> Result<(), String> {
  if options.mutant_spec.is_some() && options.mutant_edits.is_some() {
    return Err("`--mutant-spec` and `--mutant-edits` cannot be combined".to_owned());
  }

  let loaded = load_manifests(&options.root, &options.manifests_rel)?;
  loaded.require_valid_layout()?;
  let mut manifest = loaded.manifest;
  let selected_targets = resolve_targets(&manifest, &options.targets, options.all, &options.manifests_rel)?;
  let has_mutant_source = options.mutant_spec.is_some() || options.mutant_edits.is_some();

  if has_mutant_source && options.skip_mutants {
    return Err("`--skip-mutants` cannot be combined with `--mutant-spec` or `--mutant-edits`".to_owned());
  }
  if has_mutant_source && selected_targets.len() != 1 {
    return Err(format!(
      "`--mutant-spec` / `--mutant-edits` requires exactly one target mutant entry, got {}",
      selected_targets.len()
    ));
  }

  let mutant_source =
    load_mutant_source(&options.root, options.mutant_spec.as_deref(), options.mutant_edits.as_deref())?;

  let mut planned = Vec::new();
  let mut skipped_mutants = Vec::new();
  let mut refused_mutants = Vec::new();

  for (entry_id, selected_by_entry_id) in &selected_targets {
    let entry =
      manifest.entries.get(entry_id).ok_or_else(|| format!("entry `{entry_id}` disappeared from manifest"))?.clone();

    let schema_issues = validate_entry_schema(entry_id, &entry, false);
    if !schema_issues.is_empty() {
      let summary = schema_issues.iter().map(ToString::to_string).collect::<Vec<_>>().join("\n");
      return Err(summary);
    }

    let is_mutant = is_mutant_entry_id(entry_id);
    let closure = collect_qnt_closure(&options.root, &entry.spec)
      .map_err(|err| format!("collect `.qnt` closure for `{entry_id}` (`{}`): {err:?}", entry.spec))?;
    let qnt_closure_hash = compute_qnt_closure_hash(&closure);

    // `--skip-mutants` keeps a mutant as it is, so its recorded edits are no source then.
    let skip_mutants = options.skip_mutants && is_mutant;
    let recorded;
    let source = match &mutant_source {
      | MutantSource::None if !entry.mutant_edits.is_empty() && !skip_mutants => {
        recorded = MutantSource::Edits(entry.mutant_edits.clone());
        &recorded
      },
      | given => given,
    };
    let (staged_closure, mutant_differs_from_baseline) = if is_mutant {
      match source {
        | MutantSource::None => (None, false),
        | MutantSource::SpecFile(mutated_bytes) => {
          let mut staged = closure.clone();
          staged.insert(entry.spec.clone(), mutated_bytes.clone());
          let differs = staged != closure;
          (Some(staged), differs)
        },
        | MutantSource::Edits(edits) => {
          let staged = apply_mutant_edits(&entry.spec, &closure, edits)
            .map_err(|err| format!("apply mutant edits for `{entry_id}`: {err}"))?;
          let differs = staged != closure;
          (Some(staged), differs)
        },
      }
    } else {
      (None, false)
    };

    let verdict = mutant_generate_verdict(MutantGenerateFacts {
      is_mutant_entry: is_mutant,
      has_mutant_source: !matches!(source, MutantSource::None),
      mutant_differs_from_baseline,
      skip_mutants,
      selected_by_entry_id: *selected_by_entry_id,
    });

    match verdict {
      | MutantGenerateVerdict::GenerateBaseline => {
        planned.push(PlannedGeneration { entry_id: entry_id.clone(), entry, qnt_closure_hash, staged_closure: None });
      },
      | MutantGenerateVerdict::GenerateMutant => {
        // The entry names the edits that made its trace, and none for a trace from a whole spec.
        let mutant_edits = match source {
          | MutantSource::Edits(edits) => edits.clone(),
          | MutantSource::SpecFile(_) | MutantSource::None => Vec::new(),
        };
        let entry = ManifestEntry { mutant_edits, ..entry };
        planned.push(PlannedGeneration { entry_id: entry_id.clone(), entry, qnt_closure_hash, staged_closure });
      },
      | MutantGenerateVerdict::SkipMutant => {
        skipped_mutants.push(entry_id.clone());
      },
      | MutantGenerateVerdict::RefuseUnmutatedOverwrite => {
        refused_mutants.push(entry_id.clone());
      },
      | MutantGenerateVerdict::CannotSkipExplicitMutant => {
        return Err(format!(
          "[MUTANT_REGENERATE_REFUSED] `{entry_id}` was selected explicitly by entry ID and cannot be skipped with \
           `--skip-mutants`; pass `--mutant-spec <path>` or `--mutant-edits <json-path>` to regenerate it from a \
           mutated spec"
        ));
      },
      | MutantGenerateVerdict::UnexpectedMutantSource => {
        return Err(format!(
          "`--mutant-spec`, `--mutant-edits`, and recorded `mutant_edits` can only be used with a mutant entry, but \
           `{entry_id}` is a baseline entry"
        ));
      },
      | MutantGenerateVerdict::MutantSourceUnchanged => {
        return Err(format!(
          "[MUTANT_SPEC_UNCHANGED] supplied mutant source for `{entry_id}` is identical to unmutated baseline `{}`; \
           existing mutant trace was preserved",
          entry.spec
        ));
      },
      | MutantGenerateVerdict::ConflictingMutantFlags => {
        return Err("`--skip-mutants` cannot be combined with `--mutant-spec` or `--mutant-edits`".to_owned());
      },
    }
  }

  if !refused_mutants.is_empty() {
    let listed = refused_mutants.join(", ");
    return Err(format!(
      "[MUTANT_REGENERATE_REFUSED] refusing to overwrite {} mutant negative-control trace(s) from unmutated `.qnt` \
       spec(s): {listed}\nexisting mutant trace(s) were preserved untouched.\nTo proceed:\n  - regenerate one mutant \
       entry with `--mutant-edits <edits.json>`, which records the edits in its entry, or with `--mutant-spec \
       <mutated.qnt>`, or\n  - pass `--skip-mutants` when regenerating by `.qnt` spec path or `--all` to update only \
       baseline entries",
      refused_mutants.len()
    ));
  }

  if planned.is_empty() {
    return Err(format!("no entries left to generate after skipping {} mutant entry/entries", skipped_mutants.len()));
  }

  for skipped in &skipped_mutants {
    println!("itf-cache generate: preserved mutant entry {skipped} (--skip-mutants)");
  }

  let quint_bin = resolve_quint_binary(&options.root, options.quint_bin.as_deref());
  let staged_dir = TempDir::with_prefix("fraktor-itf-staged-")
    .map_err(|err| format!("create staging directory for generated traces: {err}"))?;
  let mut staged = BTreeMap::new();
  for (index, job) in planned.into_iter().enumerate() {
    let staged_path = staged_dir.path().join(format!("{index}.json"));
    let entry_id = job.entry_id.clone();
    staged.insert(entry_id, stage_trace(&options.root, &quint_bin, job, staged_path)?);
  }
  check_divergence(&options.root, &manifest, &staged)?;

  let generated_count = staged.len();
  for (entry_id, trace) in &staged {
    commit_trace(&options.root, &mut manifest, entry_id, trace)?;
  }

  let owning = staged.keys().map(|entry_id| owning_manifest(&options.manifests_rel, &manifest, entry_id));
  let updated = owning.collect::<Result<BTreeMap<_, _>, _>>()?;
  for (path, manifest) in &updated {
    let mut text = serde_json::to_string_pretty(manifest).map_err(|err| format!("serialize {path}: {err}"))?;
    text.push('\n');
    write_atomic(&options.root.join(path), text.as_bytes())?;
    println!("itf-cache generate: updated {path}");
  }
  println!("itf-cache generate: ok ({generated_count} entries in {} manifest file(s))", updated.len());
  Ok(())
}

/// Generate the trace of `job` into `staged_path`. Nothing in the repository changes here.
fn stage_trace(
  root: &Path,
  quint_bin: &str,
  job: PlannedGeneration,
  staged_path: PathBuf,
) -> Result<StagedTrace, String> {
  let (trace_bytes, trace_count) = match &job.staged_closure {
    | Some(staged) => {
      let stage_dir = stage_qnt_closure(&job.entry_id, staged)?;
      generate_trace_payload(stage_dir.path(), quint_bin, &job.entry_id, &job.entry)?
    },
    | None => generate_trace_payload(root, quint_bin, &job.entry_id, &job.entry)?,
  };
  let mut entry = job.entry;
  entry.qnt_closure_hash = job.qnt_closure_hash;
  entry.itf_json_hash = compute_sha256_hex(&trace_bytes);
  let states = compute_trace_states_fingerprint(&trace_bytes)?;
  fs::write(&staged_path, &trace_bytes).map_err(|err| format!("write {}: {err}", staged_path.display()))?;
  Ok(StagedTrace { entry, staged_path, trace_count, states })
}

/// Compare every mutant with every baseline of its `spec` as the run will leave them: by its new
/// trace when the run renews the entry, and by the cached one otherwise. A pair without a new trace
/// is not compared. Nothing is written before all pairs differ, so a refused run leaves every trace
/// and every manifest as it was.
///
/// A mutant that the run keeps and that has no trace is skipped: its first generation needs the
/// baselines, and `verify` reports it as `[MISSING_TRACE]`.
fn check_divergence(root: &Path, manifest: &Manifest, staged: &BTreeMap<String, StagedTrace>) -> Result<(), String> {
  let specs: BTreeSet<&str> = staged.values().map(|trace| trace.entry.spec.as_str()).collect();
  for spec in specs {
    let of_spec = manifest.entries.iter().filter(|(_, entry)| entry.spec == spec);
    let (mutants, baselines): (Vec<_>, Vec<_>) = of_spec.partition(|(id, _)| is_mutant_entry_id(id));
    let any_new_baseline = baselines.iter().any(|(id, _)| staged.contains_key(*id));
    let mut cached_baselines = BTreeMap::new();
    for (mutant_id, mutant) in mutants {
      let new_mutant = staged.get(mutant_id);
      let states = match new_mutant {
        | Some(trace) => trace.states.clone(),
        | None if !any_new_baseline => continue,
        | None => match load_trace_fingerprint(root, &mutant.trace).map_err(|detail| {
          let trace = mutant.trace.clone();
          refused(&VerificationIssue::InvalidTraceJson { entry_id: mutant_id.clone(), trace, detail })
        })? {
          | Some(states) => states,
          | None => continue,
        },
      };
      for &(baseline_id, baseline) in &baselines {
        let baseline_states = match staged.get(baseline_id) {
          | Some(trace) => &trace.states,
          | None if new_mutant.is_none() => continue,
          | None => cached_baselines
            .entry(baseline_id)
            .or_insert_with(|| load_baseline_fingerprint(root, baseline))
            .as_ref()
            .map_err(|detail| {
              let (entry_id, baseline_entry_id) = (mutant_id.clone(), baseline_id.clone());
              refused(&VerificationIssue::UnverifiableBaseline { entry_id, baseline_entry_id, detail: detail.clone() })
            })?,
        };
        if let Some(issue) = mutant_match_issue(mutant_id, mutant, baseline_id, states == *baseline_states) {
          return Err(refused(&issue));
        }
      }
    }
  }
  Ok(())
}

fn refused(issue: &VerificationIssue) -> String {
  format!("{issue}\nno cached trace and no manifest was changed")
}

/// Move a checked trace into the cache and record its hashes in `manifest`.
fn commit_trace(root: &Path, manifest: &mut Manifest, entry_id: &str, staged: &StagedTrace) -> Result<(), String> {
  let StagedTrace { entry, staged_path, trace_count, .. } = staged;
  let trace_bytes = fs::read(staged_path).map_err(|err| format!("read {}: {err}", staged_path.display()))?;
  write_atomic(&root.join(&entry.trace), &trace_bytes)?;
  manifest.entries.insert(entry_id.to_owned(), entry.clone());
  println!(
    "itf-cache generate: {entry_id} -> {} ({trace_count} trace(s), {} bytes, qnt={}.., itf={}..)",
    entry.trace,
    trace_bytes.len(),
    &entry.qnt_closure_hash[..12],
    &entry.itf_json_hash[..12],
  );
  Ok(())
}

fn resolve_input_file_path(repo_root: &Path, path: &Path) -> PathBuf {
  if path.is_absolute() {
    return path.to_path_buf();
  }
  let under_root = repo_root.join(path);
  if under_root.is_file() {
    return under_root;
  }
  if let Ok(cwd) = env::current_dir() {
    let under_cwd = cwd.join(path);
    if under_cwd.is_file() {
      return under_cwd;
    }
  }
  under_root
}

fn load_mutant_source(
  repo_root: &Path,
  mutant_spec: Option<&Path>,
  mutant_edits: Option<&Path>,
) -> Result<MutantSource, String> {
  if let Some(spec_path) = mutant_spec {
    let resolved = resolve_input_file_path(repo_root, spec_path);
    let bytes =
      fs::read(&resolved).map_err(|err| format!("read `--mutant-spec` file {}: {err}", resolved.display()))?;
    if let Err(err) = std::str::from_utf8(&bytes) {
      return Err(format!("`--mutant-spec` file {} is not valid UTF-8: {err}", resolved.display()));
    }
    return Ok(MutantSource::SpecFile(bytes));
  }
  if let Some(edits_path) = mutant_edits {
    let resolved = resolve_input_file_path(repo_root, edits_path);
    let raw = fs::read_to_string(&resolved)
      .map_err(|err| format!("read `--mutant-edits` file {}: {err}", resolved.display()))?;
    let edits: Vec<MutantEdit> =
      serde_json::from_str(&raw).map_err(|err| format!("parse `--mutant-edits` file {}: {err}", resolved.display()))?;
    return Ok(MutantSource::Edits(edits));
  }
  Ok(MutantSource::None)
}

fn stage_qnt_closure(entry_id: &str, closure: &BTreeMap<String, Vec<u8>>) -> Result<TempDir, String> {
  let stage_dir = TempDir::with_prefix("fraktor-itf-mutant-stage-")
    .map_err(|err| format!("create staged closure directory for `{entry_id}`: {err}"))?;
  for (rel_path, bytes) in closure {
    let dst = stage_dir.path().join(rel_path);
    if let Some(parent) = dst.parent() {
      fs::create_dir_all(parent).map_err(|err| format!("create staged dir {}: {err}", parent.display()))?;
    }
    fs::write(&dst, bytes).map_err(|err| format!("write staged spec {}: {err}", dst.display()))?;
  }
  Ok(stage_dir)
}

fn resolve_targets(
  manifest: &Manifest,
  targets: &[String],
  all: bool,
  manifests_rel: &str,
) -> Result<Vec<(String, bool)>, String> {
  if all {
    return Ok(manifest.entries.keys().map(|id| (id.clone(), false)).collect());
  }
  if targets.is_empty() {
    return Err("specify `--all` or at least one manifest entry ID or `.qnt` spec path".to_owned());
  }
  let mut selected: BTreeMap<String, bool> = BTreeMap::new();
  for target in targets {
    if manifest.entries.contains_key(target) {
      selected.insert(target.clone(), true);
      continue;
    }
    let matching_by_spec: BTreeSet<String> =
      manifest.entries.iter().filter(|(_, entry)| entry.spec == *target).map(|(id, _)| id.clone()).collect();
    if matching_by_spec.is_empty() {
      return Err(format!("target `{target}` matched neither an entry ID nor a `spec` path in `{manifests_rel}`"));
    }
    for id in matching_by_spec {
      selected.entry(id).or_insert(false);
    }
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

/// Runs Quint with the recorded parameters of `entry` and returns the trace. The recorded
/// `mutant_edits` go into a temporary copy of the spec. Nothing is written to the repository: the
/// caller stores the bytes only under the hash of the manifest (#4205).
pub(crate) fn regenerate_trace(
  root: &Path,
  quint_bin: Option<&str>,
  entry_id: &str,
  entry: &ManifestEntry,
) -> Result<Vec<u8>, String> {
  let closure = collect_qnt_closure(root, &entry.spec)
    .map_err(|err| format!("collect `.qnt` closure for `{entry_id}` (`{}`): {err:?}", entry.spec))?;
  if compute_qnt_closure_hash(&closure) != entry.qnt_closure_hash {
    return Err(format!(
      "[QNT_DRIFT] `{entry_id}`: `{}` is not the spec of the manifest; run `xtask itf-cache generate` for it",
      entry.spec
    ));
  }
  let quint_bin = resolve_quint_binary(root, quint_bin);
  if entry.mutant_edits.is_empty() {
    return generate_trace_payload(root, &quint_bin, entry_id, entry).map(|(bytes, _)| bytes);
  }
  let mutated = apply_mutant_edits(&entry.spec, &closure, &entry.mutant_edits)
    .map_err(|err| format!("apply mutant edits for `{entry_id}`: {err}"))?;
  let stage_dir = stage_qnt_closure(entry_id, &mutated)?;
  generate_trace_payload(stage_dir.path(), &quint_bin, entry_id, entry).map(|(bytes, _)| bytes)
}

/// Removes the time at which Quint ran, which it writes into two fields, so that equal parameters
/// give equal bytes (#4205).
fn drop_creation_time(trace: &mut Value) {
  if let Some(meta) = trace.get_mut("#meta").and_then(Value::as_object_mut) {
    meta.remove("timestamp");
    meta.remove("description");
  }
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
  for variable in BUCKET_VARIABLES {
    cmd.env_remove(variable);
  }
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
    let mut parsed: Value = serde_json::from_str(&raw).map_err(|err| format!("parse {}: {err}", path.display()))?;
    drop_creation_time(&mut parsed);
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
