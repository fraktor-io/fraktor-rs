// SPDX-License-Identifier: Apache-2.0
//! `xtask wasm run|reports|deps`: the CI runs of the browser Wasm prototype and of the #751
//! registration replay (#1718). `run` approves a built module and runs it in Node and in the
//! headless Chrome that `CHROME` names, then checks the reports as `reports` does. `reports` reads
//! the Node report and the headless Chrome report and decides with `wasm_reports_domain::verdict`
//! whether they agree. `deps` lists the directories of the rlibs a cargo build wrote for one
//! target, read from its `--message-format=json` output, for the `-L dependency=` flags of
//! `tools/wasm-registration/replay.sh`.
use std::{
  collections::BTreeSet,
  env,
  fs::{self, OpenOptions},
  io::{ErrorKind, Write},
  path::Path,
  process::{self, Command, Stdio},
};

use serde_json::Value;
use wasm_deps_domain::{listed, outcome, File, Outcome};
use wasm_reports_domain::{same_counts, verdict, Generation, Pair, Report, Verdict};

/// What the CLI reads from one runtime's report.
struct Read {
  facts:       Report,
  version:     String,
  artifact:    Option<String>,
  generations: Option<Vec<Generation>>,
  /// Why the report cannot pass on its own, for the log: the runner's `error`, or what is missing.
  error:       Option<String>,
}

fn sha256(value: &Value) -> Option<String> {
  let text = value.as_str()?;
  let hex = text.len() == 64 && text.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
  hex.then(|| text.to_string())
}

fn generations(value: &Value) -> Option<Vec<Generation>> {
  let list = value.as_array().filter(|list| !list.is_empty())?;
  list.iter().map(|g| Some(Generation { pongs: g["pongs"].as_u64()?, ticks: g["ticks"].as_u64()? })).collect()
}

/// The facts of a report; a field that is missing or of another type makes it incomplete, never 0.
fn read(doc: &Value, version_key: &str) -> Read {
  let ok = doc["ok"].as_bool();
  let artifact = sha256(&doc["artifactSha256"]);
  let timers = doc["openTimers"].as_u64();
  let pumps = doc["pendingPumps"].as_u64();
  let generations = generations(&doc["generations"]);
  let complete = ok.is_some() && artifact.is_some() && timers.is_some() && pumps.is_some() && generations.is_some();
  let facts = Report {
    complete,
    ok: complete && ok == Some(true),
    timers_closed: complete && timers == Some(0),
    pumps_drained: complete && pumps == Some(0),
  };
  let version = doc[version_key].as_str().unwrap_or("unknown").to_string();
  let error = match (doc["error"].as_str(), complete) {
    | (Some(error), _) => Some(error.to_string()),
    | (None, false) if doc.is_null() => Some("the runner printed no JSON report".to_string()),
    | (None, false) => Some("a field the check reads is missing or of another type".to_string()),
    | (None, true) => None,
  };
  Read { facts, version, artifact, generations, error }
}

fn load(path: &str, version_key: &str) -> Result<Read, String> {
  let raw = fs::read_to_string(path).map_err(|e| format!("{path}: {e}"))?;
  let doc = serde_json::from_str(raw.trim()).unwrap_or(Value::Null);
  Ok(read(&doc, version_key))
}

/// The browser report, or `None` when Chrome did not run and left no report file.
fn load_browser(path: &str) -> Result<Option<Read>, String> {
  match fs::metadata(path) {
    | Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
    | _ => load(path, "browser").map(Some),
  }
}

fn decide(node: &Read, browser: Option<&Read>) -> Verdict {
  let same = |a: &Option<_>, b: &Option<_>| a.is_some() && a == b;
  let unread = Report { complete: false, ok: false, timers_closed: false, pumps_drained: false };
  let pair = match browser {
    | None => Pair {
      node:          node.facts,
      browser_run:   false,
      browser:       unread,
      same_artifact: false,
      same_counts:   false,
    },
    | Some(browser) => Pair {
      node:          node.facts,
      browser_run:   true,
      browser:       browser.facts,
      same_artifact: same(&node.artifact, &browser.artifact),
      same_counts:   match (&node.generations, &browser.generations) {
        | (Some(n), Some(b)) => same_counts(n, b),
        | _ => false,
      },
    },
  };
  verdict(pair)
}

/// The step summary: the runner's platform, the runtime versions, the artifact each ran, why a
/// report cannot pass, and the verdict last.
fn summary(node: &Read, browser: Option<&Read>, verdict: Verdict) -> String {
  let digest = |r: &Read| format!("`{}`", r.artifact.as_deref().unwrap_or("missing"));
  let (version, artifact) = match browser {
    | Some(b) => (b.version.clone(), digest(b)),
    | None => ("**NOT RUN**".to_string(), "none".to_string()),
  };
  let mut errors = String::new();
  for (runtime, read) in [("Node", Some(node)), ("Chrome", browser)] {
    if let Some(error) = read.and_then(|r| r.error.as_deref()) {
      errors += &format!("{runtime} error:\n\n```text\n{}\n```\n\n", error.trim_end());
    }
  }
  format!(
    "### Browser Wasm artifact (#1718)\n\nRunner: {}/{}\n\n| Runtime | Version | Artifact SHA-256 |\n|---|---|---|\n| \
     Node | {} | {} |\n| Chrome | {version} | {artifact} |\n\n{errors}Verdict: `{}`\n",
    env::consts::OS,
    env::consts::ARCH,
    node.version,
    digest(node),
    verdict.code()
  )
}

fn reports(node: &str, browser: &str) -> Result<(), String> {
  let (node, browser) = (load(node, "node")?, load_browser(browser)?);
  let verdict = decide(&node, browser.as_ref());
  let text = summary(&node, browser.as_ref(), verdict);
  print!("{text}");
  if let Ok(path) = env::var("GITHUB_STEP_SUMMARY") {
    let mut file = OpenOptions::new().append(true).create(true).open(&path).map_err(|e| format!("{path}: {e}"))?;
    file.write_all(text.as_bytes()).map_err(|e| format!("{path}: {e}"))?;
  }
  match verdict {
    | Verdict::Agree => Ok(()),
    | other => Err(format!("wasm reports: {}", other.code())),
  }
}

/// Runs `node <script> <args>` with its stdout written to `report`, and returns its exit.
fn node(script: &Path, args: &[&str], report: Option<&Path>) -> Result<Option<i32>, String> {
  let stdout = match report {
    | Some(path) => Stdio::from(fs::File::create(path).map_err(|e| format!("{}: {e}", path.display()))?),
    | None => Stdio::inherit(),
  };
  let status = Command::new("node")
    .arg(script)
    .args(args)
    .stdout(stdout)
    .status()
    .map_err(|e| format!("node {}: {e}", script.display()))?;
  Ok(status.code())
}

const NOT_RUN: &str = "\
=====================================================================
NOT RUN: headless Chrome. CHROME is not set or empty, so only Node
ran and this check fails. Set CHROME to a Chrome binary and run it again.
=====================================================================";

/// The README sequence of the prototype: approve the module, run it in Node and in headless Chrome,
/// and check the two reports. Both runners run, so a failing one still leaves its report, and both
/// must exit 0 besides. Without `CHROME` only Node runs, the banner says so, and the run fails.
fn run(prototype: &str, module: &str, out: &str) -> Result<(), String> {
  let chrome = env::var("CHROME").ok().filter(|chrome| !chrome.is_empty());
  fs::create_dir_all(out).map_err(|e| format!("{out}: {e}"))?;
  let (dir, out) = (Path::new(prototype), Path::new(out));
  let inventory = dir.join("extensions.json");
  let (inventory, approval) = (inventory.to_string_lossy(), out.join("approval.json"));
  let approval = approval.to_string_lossy();
  let (node_report, browser_report) = (out.join("node.json"), out.join("browser.json"));
  let approved = node(&dir.join("approve.mjs"), &[module, &inventory, &approval], None)?;
  if approved != Some(0) {
    return Err(format!("approve.mjs exited with {approved:?}"));
  }
  let in_node = node(&dir.join("run-node.mjs"), &[module, &inventory, &approval], Some(&node_report))?;
  let in_browser = match &chrome {
    | Some(chrome) => {
      let args = [chrome.as_str(), module, &inventory, &approval];
      node(&dir.join("run-browser.mjs"), &args, Some(&browser_report))?
    },
    | None => {
      match fs::remove_file(&browser_report) {
        | Err(e) if e.kind() != ErrorKind::NotFound => return Err(format!("{}: {e}", browser_report.display())),
        | _ => {},
      }
      eprintln!("{NOT_RUN}");
      None
    },
  };
  reports(&node_report.to_string_lossy(), &browser_report.to_string_lossy())?;
  if (in_node, in_browser) != (Some(0), Some(0)) {
    return Err(format!("wasm run: run-node.mjs exited with {in_node:?}, run-browser.mjs with {in_browser:?}"));
  }
  Ok(())
}

/// The directories of the rlibs built for `target`, each once, as `wasm_deps_domain::listed` picks
/// the files and `wasm_deps_domain::outcome` decides whether the listing passes.
fn deps(artifacts: &str, target: &str) -> Result<(), String> {
  let raw = fs::read_to_string(artifacts).map_err(|e| format!("{artifacts}: {e}"))?;
  let component = format!("/{target}/");
  let mut dirs = BTreeSet::new();
  for line in raw.lines() {
    let row: Value = serde_json::from_str(line).map_err(|e| format!("{artifacts}: {e}"))?;
    let compiler_artifact = row["reason"] == "compiler-artifact";
    for file in row["filenames"].as_array().into_iter().flatten().filter_map(Value::as_str) {
      let facts = File { compiler_artifact, rlib: file.ends_with(".rlib"), for_target: file.contains(&component) };
      if listed(facts) {
        let dir = Path::new(file).parent().ok_or_else(|| format!("{file}: no directory"))?;
        dirs.insert(dir.display().to_string());
      }
    }
  }
  if outcome(!dirs.is_empty()) == Outcome::NoRlib {
    return Err(format!("{artifacts}: no rlib built for {target}"));
  }
  for dir in dirs {
    println!("{dir}");
  }
  Ok(())
}

pub(super) fn execute(args: &[String]) {
  let result = match args {
    | [mode, prototype, module, out] if mode == "run" => run(prototype, module, out),
    | [mode, node, browser] if mode == "reports" => reports(node, browser),
    | [mode, artifacts, target] if mode == "deps" => deps(artifacts, target),
    | _ => Err(
      "expected wasm run <prototype> <module.wasm> <out> | wasm reports <node.json> <browser.json> | wasm deps \
       <artifacts.jsonl> <target>"
        .into(),
    ),
  };
  if let Err(e) = result {
    eprintln!("{e}");
    process::exit(1);
  }
}
