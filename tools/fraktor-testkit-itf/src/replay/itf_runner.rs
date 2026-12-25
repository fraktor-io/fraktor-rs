// SPDX-License-Identifier: Apache-2.0

use std::{
  env,
  fs::OpenOptions,
  io::Write,
  path::{Path, PathBuf},
  thread,
};

use anyhow::{anyhow, ensure, Context, Result};
use itf::{Trace, Value};
use serde::Deserialize;
use serde_json::{Map, Value as JsonValue};

#[cfg(not(target_arch = "wasm32"))]
use super::CacheKeyConfig;
use super::{ItfStep, ReplayDriver, StepView};
use crate::cache::CacheVerifier;

#[cfg(test)]
#[path = "itf_runner_test.rs"]
mod tests;

const BUNDLE_FORMAT_V1: &str = "fraktor-itf-bundle-v1";
const ROOT_ENV_VAR: &str = "FRAKTOR_ITF_CACHE_ROOT";
const EVIDENCE_ENV_VAR: &str = "FRAKTOR_MBT_TRACE_EVIDENCE";
const TEST_NAME_ENV_VAR: &str = "FRAKTOR_MBT_TEST_NAME";

#[derive(Deserialize)]
struct TraceBundle {
  format: String,
  traces: Vec<Trace<Value>>,
}

/// Pure-Rust in-process verifier and replayer for hash-verified cached ITF JSON traces.
pub struct ItfRunner;

impl ItfRunner {
  /// Discovers the repository root (from `FRAKTOR_ITF_CACHE_ROOT` or walking up from `start_dir`),
  /// verifies BOTH `qnt_closure_hash` and `itf_json_hash` for `entry_id`, and replays the verified
  /// ITF trace(s) directly in Rust with zero Node.js / `quint` process spawn.
  ///
  /// # Errors
  ///
  /// Returns an error if the manifest or files are missing, either SHA-256 hash disagrees, ITF
  /// decoding fails, or the driver state diverges from the specification state.
  pub fn replay_entry<D: ReplayDriver>(start_dir: &Path, entry_id: &str, driver: D) -> Result<()> {
    let repo_root = resolve_repo_root(start_dir)?;
    Self::replay_entry_in(&repo_root, entry_id, driver)
  }

  /// Verifies BOTH `qnt_closure_hash` and `itf_json_hash` for `entry_id` inside `repo_root` and
  /// replays the verified ITF trace(s) directly in Rust with zero child processes.
  ///
  /// When `FRAKTOR_MBT_TRACE_EVIDENCE` is set to a non-empty path, appends a JSONL trace-evidence
  /// record matching `quint-shim` / `xtask mbt-trace-evidence` after verification and replay of at
  /// least one step.
  ///
  /// # Errors
  ///
  /// Returns an error if verification fails, ITF parsing fails, evidence recording fails, or the
  /// driver state diverges.
  pub fn replay_entry_in<D: ReplayDriver>(repo_root: &Path, entry_id: &str, driver: D) -> Result<()> {
    let evidence_path = env::var_os(EVIDENCE_ENV_VAR).filter(|v| !v.is_empty()).map(PathBuf::from);
    let test_name = resolve_test_name()?;
    Self::replay_entry_with_evidence(repo_root, entry_id, driver, evidence_path.as_deref(), test_name.as_deref())
  }

  fn replay_entry_with_evidence<D: ReplayDriver>(
    repo_root: &Path,
    entry_id: &str,
    driver: D,
    evidence_path: Option<&Path>,
    test_name: Option<&str>,
  ) -> Result<()> {
    let verifier = CacheVerifier::open(repo_root)?;
    let trace_bytes = verifier.verify_and_load_trace(entry_id)?;
    let spec = verifier
      .manifest()
      .entries
      .get(entry_id)
      .map(|entry| entry.spec.as_str())
      .ok_or_else(|| anyhow!("verified manifest entry `{entry_id}` disappeared"))?;
    let (steps_executed, replay_result) = replay_bytes_counting(&trace_bytes, driver);
    if steps_executed > 0 {
      if let Some(path) = evidence_path {
        record_trace_evidence(path, spec, test_name, steps_executed)?;
      }
    }
    replay_result.with_context(|| format!("cached ITF replay failed for manifest entry `{entry_id}`"))
  }

  /// Parses raw ITF JSON bytes (either a single ITF trace or a `fraktor-itf-bundle-v1` multi-trace
  /// bundle) and replays every trace and step against `driver`.
  ///
  /// # Errors
  ///
  /// Returns an error if the JSON is malformed, contains zero traces, has an anonymous action, or
  /// the implementation state diverges from the specification state.
  pub fn replay_bytes<D: ReplayDriver>(trace_bytes: &[u8], driver: D) -> Result<()> {
    replay_bytes_counting(trace_bytes, driver).1
  }

  /// Replays a `quint-connect` config (`RunConfig` or `TestConfig`) against the corresponding
  /// hash-verified cached ITF manifest entry derived from `config`.
  ///
  /// # Errors
  ///
  /// Returns an error if verification fails, ITF parsing fails, evidence recording fails, or the
  /// driver state diverges.
  #[cfg(not(target_arch = "wasm32"))]
  pub fn replay_config<D: ReplayDriver, C: CacheKeyConfig>(
    start_dir: impl AsRef<Path>,
    config: &C,
    driver: D,
  ) -> Result<()> {
    let entry_id = config.cache_entry_id();
    Self::replay_entry(start_dir.as_ref(), &entry_id, driver)
  }

  /// Verifies the cached ITF manifest entry `entry_id` and returns the number of traces contained
  /// in its verified ITF payload.
  ///
  /// # Errors
  ///
  /// Returns an error if verification fails, the JSON is malformed, or the payload has zero traces.
  pub fn verified_trace_count(start_dir: impl AsRef<Path>, entry_id: &str) -> Result<usize> {
    let repo_root = resolve_repo_root(start_dir.as_ref())?;
    let verifier = CacheVerifier::open(&repo_root)?;
    let trace_bytes = verifier.verify_and_load_trace(entry_id)?;
    let traces = parse_traces(&trace_bytes)?;
    ensure!(!traces.is_empty(), "cached ITF payload for `{entry_id}` contains zero traces");
    Ok(traces.len())
  }

  /// Verifies the cached ITF manifest entry derived from `config` and returns its trace count.
  ///
  /// # Errors
  ///
  /// Returns an error if verification fails, the JSON is malformed, or the payload has zero traces.
  #[cfg(not(target_arch = "wasm32"))]
  pub fn verified_trace_count_for_config<C: CacheKeyConfig>(start_dir: impl AsRef<Path>, config: &C) -> Result<usize> {
    let entry_id = config.cache_entry_id();
    Self::verified_trace_count(start_dir, &entry_id)
  }

  /// Verifies a cached invariant-violation counterexample ITF trace (both `qnt_closure_hash` and
  /// `itf_json_hash`), records trace evidence when `FRAKTOR_MBT_TRACE_EVIDENCE` is set, and asserts
  /// that the final state's `mbt::actionTaken` equals `expected_action`.
  ///
  /// # Errors
  ///
  /// Returns an error if hash verification fails, ITF parsing fails, any trace is empty, evidence
  /// recording fails, or the final action does not match `expected_action`.
  pub fn verify_counterexample_action(
    start_dir: impl AsRef<Path>,
    entry_id: &str,
    expected_action: &str,
  ) -> Result<()> {
    let repo_root = resolve_repo_root(start_dir.as_ref())?;
    let verifier = CacheVerifier::open(&repo_root)?;
    let trace_bytes = verifier.verify_and_load_trace(entry_id)?;
    let spec = verifier
      .manifest()
      .entries
      .get(entry_id)
      .map(|entry| entry.spec.as_str())
      .ok_or_else(|| anyhow!("verified manifest entry `{entry_id}` disappeared"))?;
    let traces = parse_traces(&trace_bytes)?;
    ensure!(!traces.is_empty(), "cached counterexample `{entry_id}` contains zero traces");
    let mut total_steps = 0_usize;
    let mut last_action: Option<String> = None;
    for (idx, trace) in traces.iter().enumerate() {
      ensure!(!trace.states.is_empty(), "cached counterexample `{entry_id}` trace {} has zero states", idx + 1);
      total_steps += trace.states.len();
      if let Some(last) = trace.states.last() {
        if let Value::Record(record) = &last.value {
          if let Some(Value::String(action)) = record.get("mbt::actionTaken") {
            last_action = Some(action.clone());
          }
        }
      }
    }
    if total_steps > 0 {
      let evidence_path = env::var_os(EVIDENCE_ENV_VAR).filter(|v| !v.is_empty()).map(PathBuf::from);
      let test_name = resolve_test_name()?;
      if let Some(path) = evidence_path.as_deref() {
        record_trace_evidence(path, spec, test_name.as_deref(), total_steps)?;
      }
    }
    ensure!(
      last_action.as_deref() == Some(expected_action),
      "cached counterexample `{entry_id}` violated invariant at {:?}, expected `{expected_action}`",
      last_action
    );
    Ok(())
  }
}

fn replay_bytes_counting<D: ReplayDriver>(trace_bytes: &[u8], mut driver: D) -> (usize, Result<()>) {
  let traces = match parse_traces(trace_bytes) {
    | Ok(traces) => traces,
    | Err(err) => return (0, Err(err)),
  };
  if traces.is_empty() {
    return (0, Err(anyhow!("cached ITF payload contains zero traces")));
  }

  let config = D::config();
  let mut steps_executed = 0_usize;
  for (trace_idx, trace) in traces.into_iter().enumerate() {
    if trace.states.is_empty() {
      return (steps_executed, Err(anyhow!("cached ITF trace {} contains zero states", trace_idx + 1)));
    }
    for (step_idx, state) in trace.states.into_iter().enumerate() {
      let Value::Record(record) = state.value else {
        return (
          steps_executed,
          Err(anyhow!("expected ITF state {} in trace {} to be a Record", step_idx, trace_idx + 1)),
        );
      };
      let step = match ItfStep::from_record(record, &config)
        .with_context(|| format!("decode step {step_idx} of trace {}", trace_idx + 1))
      {
        | Ok(step) => step,
        | Err(err) => return (steps_executed, Err(err)),
      };
      if step.action_taken().is_empty() {
        return (steps_executed, Err(anyhow!("anonymous action found at step {step_idx} of trace {}", trace_idx + 1)));
      }

      if let Err(err) = driver.step(&step).with_context(|| {
        format!("driver failed on `{}` at step {step_idx} of trace {}", step.action_taken(), trace_idx + 1)
      }) {
        return (steps_executed, Err(err));
      }

      let spec_state = match D::State::deserialize(step.into_state())
        .with_context(|| format!("deserialize specification state at step {step_idx} of trace {}", trace_idx + 1))
      {
        | Ok(state) => state,
        | Err(err) => return (steps_executed, Err(err)),
      };
      let driver_state = match driver
        .observe_state()
        .with_context(|| format!("observe driver state at step {step_idx} of trace {}", trace_idx + 1))
      {
        | Ok(state) => state,
        | Err(err) => return (steps_executed, Err(err)),
      };

      steps_executed += 1;

      // Put `spec_state` on the left and `driver_state` on the right to match `quint-connect`.
      if spec_state != driver_state {
        return (
          steps_executed,
          Err(anyhow!(
            "state invariant failed at step {step_idx} of trace {}:\nspecification: {spec_state:#?}\nimplementation: \
             {driver_state:#?}",
            trace_idx + 1
          )),
        );
      }
    }
  }

  (steps_executed, Ok(()))
}

fn resolve_test_name() -> Result<Option<String>> {
  if let Some(raw) = env::var_os(TEST_NAME_ENV_VAR) {
    let text = raw.into_string().map_err(|_| anyhow!("{TEST_NAME_ENV_VAR} is not valid UTF-8"))?;
    let trimmed = text.trim();
    if !trimmed.is_empty() {
      return Ok(Some(trimmed.to_owned()));
    }
  }
  let current = thread::current();
  Ok(current.name().map(str::trim).filter(|name| !name.is_empty()).map(str::to_owned))
}

fn record_trace_evidence(path: &Path, spec: &str, test_name: Option<&str>, steps: usize) -> Result<()> {
  let mut record = Map::new();
  record.insert("spec".into(), JsonValue::String(spec.replace('\\', "/")));
  if let Some(name) = test_name.map(str::trim).filter(|name| !name.is_empty()) {
    record.insert("test".into(), JsonValue::String(name.to_owned()));
  }
  record.insert("steps".into(), JsonValue::from(steps));
  record.insert("exit_code".into(), JsonValue::from(0));
  record.insert("mode".into(), JsonValue::String("quint-connect".to_owned()));
  let mut line = serde_json::to_string(&JsonValue::Object(record)).context("serialize cached ITF evidence record")?;
  line.push('\n');
  let mut file = OpenOptions::new()
    .create(true)
    .append(true)
    .open(path)
    .with_context(|| format!("open trace evidence file {}", path.display()))?;
  file.write_all(line.as_bytes()).with_context(|| format!("write trace evidence file {}", path.display()))
}

fn resolve_repo_root(start_dir: &Path) -> Result<PathBuf> {
  if let Ok(explicit) = env::var(ROOT_ENV_VAR) {
    if !explicit.trim().is_empty() {
      return Ok(PathBuf::from(explicit));
    }
  }
  Ok(CacheVerifier::discover_repo_root(start_dir)?)
}

fn parse_traces(trace_bytes: &[u8]) -> Result<Vec<Trace<Value>>> {
  let probe: JsonValue = serde_json::from_slice(trace_bytes).context("parse cached ITF JSON")?;
  if probe.get("traces").is_some() {
    let bundle: TraceBundle = serde_json::from_slice(trace_bytes).context("parse cached ITF trace bundle")?;
    ensure!(
      bundle.format == BUNDLE_FORMAT_V1,
      "unsupported cached ITF bundle format `{}` (expected `{BUNDLE_FORMAT_V1}`)",
      bundle.format
    );
    Ok(bundle.traces)
  } else {
    let single: Trace<Value> = serde_json::from_slice(trace_bytes).context("parse single cached ITF trace")?;
    Ok(vec![single])
  }
}
