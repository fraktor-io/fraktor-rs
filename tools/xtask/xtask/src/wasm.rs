// SPDX-License-Identifier: Apache-2.0
//! `xtask wasm`: WebAssembly CI helpers (#1718):
//! - `xtask wasm deps <artifacts.jsonl> <target>`: lists the directories of the rlibs a cargo build
//!   wrote for one target, read from its `--message-format=json` output, for the `-L dependency=`
//!   flags of `tools/wasm-registration/replay.sh`.
//! - `xtask wasm check-reports <node.json> <browser.json>`: verifies that the Node and headless
//!   Chrome reports from `tools/wasm-browser-prototype` both pass and agree.
use std::{fs, path::Path, process};

use serde_json::Value;
use wasm_deps_domain::{first, listed, outcome, Outcome};
use wasm_report_domain::{check_reports, GenerationCounts, RuntimeReport, Verdict};

/// The directories of the rlibs built for `target`, each once and in order.
/// `wasm_deps_domain::listed` picks the files, `wasm_deps_domain::first` leaves out every directory
/// already listed, and `wasm_deps_domain::outcome` decides whether the listing passes.
fn deps(artifacts: &str, target: &str) -> Result<(), String> {
  let raw = fs::read_to_string(artifacts).map_err(|e| format!("{artifacts}: {e}"))?;
  let mut dirs: Vec<Vec<u8>> = Vec::new();
  for line in raw.lines() {
    let row: Value = serde_json::from_str(line).map_err(|e| format!("{artifacts}: {e}"))?;
    let compiler_artifact = row["reason"] == "compiler-artifact";
    for file in row["filenames"].as_array().into_iter().flatten().filter_map(Value::as_str) {
      if listed(compiler_artifact, file.as_bytes(), target.as_bytes()) {
        let dir = Path::new(file).parent().ok_or_else(|| format!("{file}: no directory"))?;
        dirs.push(dir.display().to_string().into_bytes());
      }
    }
  }
  let mut printed: Vec<&[u8]> = (0..dirs.len()).filter(|&i| first(&dirs, i)).map(|i| dirs[i].as_slice()).collect();
  if outcome(!printed.is_empty()) == Outcome::NoRlib {
    return Err(format!("{artifacts}: no rlib built for {target}"));
  }
  printed.sort_unstable();
  for dir in printed {
    println!("{}", String::from_utf8_lossy(dir));
  }
  Ok(())
}

fn parse_generations(path: &str, value: &Value) -> Result<Vec<GenerationCounts>, String> {
  let rows = value.as_array().ok_or_else(|| format!("{path}: expected generations array"))?;
  let mut out = Vec::with_capacity(rows.len());
  for (idx, row) in rows.iter().enumerate() {
    let generation_u64 =
      row["generation"].as_u64().ok_or_else(|| format!("{path}: generations[{idx}].generation must be a u32"))?;
    let generation =
      u32::try_from(generation_u64).map_err(|_| format!("{path}: generations[{idx}].generation overflows u32"))?;
    let pongs = row["pongs"].as_u64().ok_or_else(|| format!("{path}: generations[{idx}].pongs must be a u64"))?;
    let ticks = row["ticks"].as_u64().ok_or_else(|| format!("{path}: generations[{idx}].ticks must be a u64"))?;
    out.push(GenerationCounts { generation, pongs, ticks });
  }
  Ok(out)
}

fn read_report(path: &str) -> Result<RuntimeReport, String> {
  let raw = fs::read_to_string(path).map_err(|e| format!("{path}: {e}"))?;
  let row: Value = serde_json::from_str(&raw).map_err(|e| format!("{path}: {e}"))?;
  let ok = row["ok"].as_bool().ok_or_else(|| format!("{path}: missing boolean field `ok`"))?;
  if !ok {
    return Ok(RuntimeReport {
      artifact_sha256: row["artifactSha256"].as_str().unwrap_or("").as_bytes().to_vec(),
      ok:              false,
      open_timers:     row["openTimers"].as_u64().unwrap_or(0),
      pending_pumps:   row["pendingPumps"].as_u64().unwrap_or(0),
      generations:     Vec::new(),
    });
  }
  let artifact_sha256 = row["artifactSha256"]
    .as_str()
    .ok_or_else(|| format!("{path}: missing string field `artifactSha256`"))?
    .as_bytes()
    .to_vec();
  let open_timers = row["openTimers"].as_u64().ok_or_else(|| format!("{path}: missing u64 field `openTimers`"))?;
  let pending_pumps =
    row["pendingPumps"].as_u64().ok_or_else(|| format!("{path}: missing u64 field `pendingPumps`"))?;
  let generations = parse_generations(path, &row["generations"])?;
  Ok(RuntimeReport { artifact_sha256, ok, open_timers, pending_pumps, generations })
}

fn verdict_label(verdict: Verdict) -> &'static str {
  match verdict {
    | Verdict::Pass => "pass",
    | Verdict::NodeNotOk => "node-not-ok",
    | Verdict::BrowserNotOk => "browser-not-ok",
    | Verdict::EmptyArtifactDigest => "empty-artifact-digest",
    | Verdict::ArtifactDigestMismatch => "artifact-digest-mismatch",
    | Verdict::OpenTimersRemaining => "open-timers-remaining",
    | Verdict::PendingPumpsRemaining => "pending-pumps-remaining",
    | Verdict::EmptyGenerations => "empty-generations",
    | Verdict::GenerationCountsMismatch => "generation-counts-mismatch",
  }
}

fn run_check_reports(node_path: &str, browser_path: &str) -> Result<(), String> {
  let node = read_report(node_path)?;
  let browser = read_report(browser_path)?;
  let verdict = check_reports(&node, &browser);
  if verdict != Verdict::Pass {
    return Err(format!(
      "wasm report check failed ({}): node={node_path} browser={browser_path}",
      verdict_label(verdict)
    ));
  }
  println!("ok: artifact={} generations={}", String::from_utf8_lossy(&node.artifact_sha256), node.generations.len());
  Ok(())
}

pub(super) fn execute(args: &[String]) {
  let result = match args {
    | [mode, artifacts, target] if mode == "deps" => deps(artifacts, target),
    | [mode, node_path, browser_path] if mode == "check-reports" => run_check_reports(node_path, browser_path),
    | _ => {
      Err("expected `wasm deps <artifacts.jsonl> <target>` or `wasm check-reports <node.json> <browser.json>`".into())
    },
  };
  if let Err(e) = result {
    eprintln!("{e}");
    process::exit(1);
  }
}
