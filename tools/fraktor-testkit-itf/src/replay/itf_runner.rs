// SPDX-License-Identifier: Apache-2.0

use std::{
  env,
  path::{Path, PathBuf},
};

use anyhow::{bail, ensure, Context, Result};
use itf::{Trace, Value};
use serde::Deserialize;
use serde_json::Value as JsonValue;

use super::{ItfStep, ReplayDriver, StepView};
use crate::cache::CacheVerifier;

#[cfg(test)]
#[path = "itf_runner_test.rs"]
mod tests;

const BUNDLE_FORMAT_V1: &str = "fraktor-itf-bundle-v1";
const ROOT_ENV_VAR: &str = "FRAKTOR_ITF_CACHE_ROOT";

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
  /// # Errors
  ///
  /// Returns an error if verification fails, ITF parsing fails, or the driver state diverges.
  pub fn replay_entry_in<D: ReplayDriver>(repo_root: &Path, entry_id: &str, driver: D) -> Result<()> {
    let verifier = CacheVerifier::open(repo_root)?;
    let trace_bytes = verifier.verify_and_load_trace(entry_id)?;
    Self::replay_bytes(&trace_bytes, driver)
      .with_context(|| format!("cached ITF replay failed for manifest entry `{entry_id}`"))
  }

  /// Parses raw ITF JSON bytes (either a single ITF trace or a `fraktor-itf-bundle-v1` multi-trace
  /// bundle) and replays every trace and step against `driver`.
  ///
  /// # Errors
  ///
  /// Returns an error if the JSON is malformed, contains zero traces, has an anonymous action, or
  /// the implementation state diverges from the specification state.
  pub fn replay_bytes<D: ReplayDriver>(trace_bytes: &[u8], mut driver: D) -> Result<()> {
    let traces = parse_traces(trace_bytes)?;
    ensure!(!traces.is_empty(), "cached ITF payload contains zero traces");

    let config = D::config();
    for (trace_idx, trace) in traces.into_iter().enumerate() {
      ensure!(!trace.states.is_empty(), "cached ITF trace {} contains zero states", trace_idx + 1);
      for (step_idx, state) in trace.states.into_iter().enumerate() {
        let Value::Record(record) = state.value else {
          bail!("expected ITF state {} in trace {} to be a Record", step_idx, trace_idx + 1);
        };
        let step = ItfStep::from_record(record, &config)
          .with_context(|| format!("decode step {step_idx} of trace {}", trace_idx + 1))?;
        ensure!(
          !step.action_taken().is_empty(),
          "anonymous action found at step {step_idx} of trace {}",
          trace_idx + 1
        );

        driver.step(&step).with_context(|| {
          format!("driver failed on `{}` at step {step_idx} of trace {}", step.action_taken(), trace_idx + 1)
        })?;

        let spec_state = D::State::deserialize(step.into_state())
          .with_context(|| format!("deserialize specification state at step {step_idx} of trace {}", trace_idx + 1))?;
        let driver_state = driver
          .observe_state()
          .with_context(|| format!("observe driver state at step {step_idx} of trace {}", trace_idx + 1))?;

        // Put `spec_state` on the left and `driver_state` on the right to match `quint-connect`.
        if spec_state != driver_state {
          bail!(
            "state invariant failed at step {step_idx} of trace {}:\nspecification: {spec_state:#?}\nimplementation: \
             {driver_state:#?}",
            trace_idx + 1
          );
        }
      }
    }

    Ok(())
  }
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
