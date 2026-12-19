// SPDX-License-Identifier: Apache-2.0
use std::{
  fs,
  path::{Path, PathBuf},
  process::{Command, Output},
  sync::OnceLock,
};

use serde_json::{json, Value};
use tempfile::{tempdir, TempDir};
use wasm_reports_domain::{verdict, Pair, Report};

// The CI workflow replay package and xtask both run this test.
fn cli() -> &'static Path {
  static CLI: OnceLock<PathBuf> = OnceLock::new();
  CLI.get_or_init(|| {
    let output = Command::new(env!("CARGO"))
      .args(["build", "--locked", "-p", "xtask", "--bin", "xtask", "--message-format=json"])
      .output()
      .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8(output.stdout)
      .unwrap()
      .lines()
      .filter_map(|line| serde_json::from_str::<Value>(line).ok())
      .find_map(|row| row["executable"].as_str().map(PathBuf::from))
      .unwrap()
  })
}

/// Runs `xtask wasm <args>` in `root` without a step summary to append to.
fn run_cli(root: &Path, args: &[&str]) -> Output {
  Command::new(cli()).arg("wasm").args(args).env_remove("GITHUB_STEP_SUMMARY").current_dir(root).output().unwrap()
}

/// A change to the reports the CLI reads, never to the trace.
#[derive(Clone, Copy, PartialEq)]
enum Mutant {
  None,
  /// The Node runner printed `ok: false`, as it does when a check of the scenario failed.
  NodeNotOk,
  /// Chrome ran other bytes than Node, so its report names another artifact SHA-256.
  OtherArtifact,
  /// No Chrome binary was given, so only Node ran and no browser report exists.
  NoChrome,
  /// The Node report lacks `openTimers`, which must make it incomplete rather than read as 0.
  MissingField,
}

#[derive(Debug, PartialEq)]
struct Divergence {
  step:     usize,
  action:   &'static str,
  field:    &'static str,
  expected: String,
  actual:   String,
}

const ARTIFACT: &str = "9441407f00000000000000000000000000000000000000000000000000025ad1";
const OTHER: &str = "0000000000000000000000000000000000000000000000000000000000000001";

fn report(state: &Value, runtime: &str) -> Report {
  let flag = |name: &str| state["current"][runtime][name].as_bool().unwrap();
  Report {
    complete:      flag("complete"),
    ok:            flag("ok"),
    timers_closed: flag("timersClosed"),
    pumps_drained: flag("pumpsDrained"),
  }
}

fn facts(state: &Value) -> Pair {
  let flag = |name: &str| state["current"][name].as_bool().unwrap();
  Pair {
    node:          report(state, "node"),
    browser_run:   flag("browserRun"),
    browser:       report(state, "browser"),
    same_artifact: flag("sameArtifact"),
    same_counts:   flag("sameCounts"),
  }
}

/// The report a runner prints for `facts`: an incomplete one is what a runner prints when it fails
/// before the scenario ends.
fn document(runtime: &str, facts: Report, artifact: &str, first_pongs: u64) -> Value {
  if !facts.complete {
    return json!({"runtime": runtime, "ok": false, "error": "timed out waiting for the page report after 30000 ms"});
  }
  let generation = |pongs: u64, ticks: u64| json!({"generation": 1, "events": [], "pongs": pongs, "ticks": ticks});
  json!({
    "runtime": runtime,
    "node": "v24.22.3",
    "browser": "HeadlessChrome/159.0.8154.108",
    "artifactSha256": artifact,
    "ok": facts.ok,
    "openTimers": if facts.timers_closed { 0 } else { 1 },
    "pendingPumps": if facts.pumps_drained { 0 } else { 2 },
    "generations": [generation(first_pongs, 1), generation(3, 0), generation(5, 1)],
  })
}

/// Writes the reports of one trace state, the browser one only when Chrome ran, and returns the
/// verdict code the CLI printed, with whether its exit agreed with it.
fn observe(pair: Pair, mutant: Mutant, root: &Path) -> String {
  let node = Report { ok: pair.node.ok && mutant != Mutant::NodeNotOk, ..pair.node };
  let browser_artifact = if pair.same_artifact && mutant != Mutant::OtherArtifact { ARTIFACT } else { OTHER };
  let browser_pongs = if pair.same_counts { 5 } else { 4 };
  let mut node = document("node", node, ARTIFACT, 5);
  if mutant == Mutant::MissingField {
    node.as_object_mut().unwrap().remove("openTimers");
  }
  fs::write(root.join("node.json"), node.to_string()).unwrap();
  if pair.browser_run && mutant != Mutant::NoChrome {
    let browser = document("browser", pair.browser, browser_artifact, browser_pongs);
    fs::write(root.join("browser.json"), browser.to_string()).unwrap();
  }
  let output = run_cli(root, &["reports", "node.json", "browser.json"]);
  let stdout = String::from_utf8_lossy(&output.stdout);
  let code = stdout.lines().find_map(|l| l.strip_prefix("Verdict: `").and_then(|v| v.strip_suffix('`')));
  let code = code
    .unwrap_or_else(|| panic!("exit {:?}: {stdout}{}", output.status.code(), String::from_utf8_lossy(&output.stderr)));
  if output.status.success() != (code == "agree") {
    return format!("{code} (exit {:?})", output.status.code());
  }
  code.to_string()
}

fn replay(mutant: Mutant) -> Result<(), Divergence> {
  let trace: Value = serde_json::from_str(include_str!("data/wasm_reports.json")).unwrap();
  let states = trace["states"].as_array().unwrap();
  assert_eq!(states.len(), 15);
  for (step, state) in states.iter().enumerate() {
    let action = if step == 0 { "init" } else { "step" };
    let expected = state["result"].as_str().unwrap();
    let domain = verdict(facts(state)).code();
    if domain != expected {
      let (expected, actual) = (expected.to_string(), domain.to_string());
      return Err(Divergence { step, action, field: "domain", expected, actual });
    }
    let root = tempdir().unwrap();
    let actual = observe(facts(state), mutant, root.path());
    if actual != expected {
      return Err(Divergence { step, action, field: "result", expected: expected.to_string(), actual });
    }
  }
  Ok(())
}

#[test]
fn replays_wasm_reports_trace() {
  assert_eq!(replay(Mutant::None), Ok(()));
}

#[test]
fn node_not_ok_diverges() {
  let divergence = Divergence {
    step:     0,
    action:   "init",
    field:    "result",
    expected: "agree".to_string(),
    actual:   "failed".to_string(),
  };
  assert_eq!(replay(Mutant::NodeNotOk), Err(divergence));
}

#[test]
fn no_chrome_diverges() {
  let divergence = Divergence {
    step:     0,
    action:   "init",
    field:    "result",
    expected: "agree".to_string(),
    actual:   "browser-not-run".to_string(),
  };
  assert_eq!(replay(Mutant::NoChrome), Err(divergence));
}

#[test]
fn missing_field_diverges() {
  let divergence = Divergence {
    step:     0,
    action:   "init",
    field:    "result",
    expected: "agree".to_string(),
    actual:   "incomplete".to_string(),
  };
  assert_eq!(replay(Mutant::MissingField), Err(divergence));
}

#[test]
fn other_artifact_diverges() {
  let divergence = Divergence {
    step:     0,
    action:   "init",
    field:    "result",
    expected: "agree".to_string(),
    actual:   "digest-mismatch".to_string(),
  };
  assert_eq!(replay(Mutant::OtherArtifact), Err(divergence));
}

/// A field that is missing or of another type makes the report incomplete instead of reading as 0.
#[test]
fn missing_or_mistyped_fields_are_incomplete() {
  let clean = Report { complete: true, ok: true, timers_closed: true, pumps_drained: true };
  let base = document("node", clean, ARTIFACT, 5);
  let broken = [
    ("/openTimers", Value::Null),
    ("/pendingPumps", json!("0")),
    ("/artifactSha256", json!("9441407f")),
    ("/ok", json!("true")),
    ("/generations", json!([])),
    ("/generations/1/ticks", json!(-1)),
  ];
  for (pointer, value) in broken {
    let root = tempdir().unwrap();
    let mut node = base.clone();
    *node.pointer_mut(pointer).unwrap() = value.clone();
    fs::write(root.path().join("node.json"), node.to_string()).unwrap();
    fs::write(root.path().join("browser.json"), document("browser", clean, ARTIFACT, 5).to_string()).unwrap();
    let output = run_cli(root.path(), &["reports", "node.json", "browser.json"]);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{pointer} {value}: {stderr}");
    assert_eq!(stderr.trim(), "wasm reports: incomplete", "{pointer} {value}");
  }
}

/// A runner that printed nothing, or something that is not JSON, leaves an incomplete report, and
/// the summary says why.
#[test]
fn empty_or_unreadable_browser_report_is_incomplete() {
  let clean = Report { complete: true, ok: true, timers_closed: true, pumps_drained: true };
  let cases = [
    ("", "the runner printed no JSON report"),
    ("Chrome did not start", "the runner printed no JSON report"),
    (
      r#"{"runtime":"browser","ok":false,"error":"Chrome did not start: spawn /nonexistent/chrome ENOENT"}"#,
      "Chrome did not start: spawn /nonexistent/chrome ENOENT",
    ),
  ];
  for (browser, reason) in cases {
    let root = tempdir().unwrap();
    fs::write(root.path().join("node.json"), document("node", clean, ARTIFACT, 5).to_string()).unwrap();
    fs::write(root.path().join("browser.json"), browser).unwrap();
    let output = run_cli(root.path(), &["reports", "node.json", "browser.json"]);
    let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
    assert_eq!(output.status.code(), Some(1), "{browser}: {stderr}");
    assert_eq!(stderr.trim(), "wasm reports: incomplete", "{browser}");
    assert!(stdout.contains(&format!("Chrome error:\n\n```text\n{reason}\n```")), "{browser}: {stdout}");
  }
}

/// A different number of generations is a count mismatch, even when the common ones agree.
#[test]
fn fewer_generations_mismatch() {
  let clean = Report { complete: true, ok: true, timers_closed: true, pumps_drained: true };
  let root = tempdir().unwrap();
  let mut browser = document("browser", clean, ARTIFACT, 5);
  browser["generations"].as_array_mut().unwrap().pop();
  fs::write(root.path().join("node.json"), document("node", clean, ARTIFACT, 5).to_string()).unwrap();
  fs::write(root.path().join("browser.json"), browser.to_string()).unwrap();
  let output = run_cli(root.path(), &["reports", "node.json", "browser.json"]);
  assert_eq!(output.status.code(), Some(1));
  assert_eq!(String::from_utf8_lossy(&output.stderr).trim(), "wasm reports: count-mismatch");
}

/// The step summary names both runtime versions and the artifact.
#[test]
fn summary_names_both_versions() {
  let clean = Report { complete: true, ok: true, timers_closed: true, pumps_drained: true };
  let root = tempdir().unwrap();
  let summary = root.path().join("summary.md");
  fs::write(root.path().join("node.json"), document("node", clean, ARTIFACT, 5).to_string()).unwrap();
  fs::write(root.path().join("browser.json"), document("browser", clean, ARTIFACT, 5).to_string()).unwrap();
  let output = Command::new(cli())
    .args(["wasm", "reports", "node.json", "browser.json"])
    .env("GITHUB_STEP_SUMMARY", &summary)
    .current_dir(root.path())
    .output()
    .unwrap();
  assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
  let text = fs::read_to_string(summary).unwrap();
  assert!(text.contains(&format!("| Node | v24.22.3 | `{ARTIFACT}` |")), "{text}");
  assert!(text.contains(&format!("| Chrome | HeadlessChrome/159.0.8154.108 | `{ARTIFACT}` |")), "{text}");
  assert!(text.ends_with("Verdict: `agree`\n"), "{text}");
}

/// `deps` lists each directory of the rlibs built for the target once, and leaves out host rlibs
/// and other files.
#[test]
fn deps_lists_target_rlib_directories() {
  let root = tempdir().unwrap();
  let target = "/r/target/wasm32-unknown-unknown/debug/build";
  let rows = [
    json!({"reason": "compiler-artifact", "filenames": [format!("{target}/fraktor-actor-port/aa/out/libfraktor_actor_port-aa.rlib")]}),
    json!({"reason": "compiler-artifact", "filenames": [format!("{target}/fraktor-actor-port/aa/out/libfraktor_actor_port-aa.rmeta"), format!("{target}/spin/bb/out/libspin-bb.rlib")]}),
    json!({"reason": "compiler-artifact", "filenames": ["/r/target/debug/build/serde_derive/cc/out/libserde_derive-cc.dylib", "/r/target/debug/build/syn/dd/out/libsyn-dd.rlib"]}),
    json!({"reason": "build-finished", "success": true}),
  ];
  let text: String = rows.iter().map(|row| format!("{row}\n")).collect();
  fs::write(root.path().join("artifacts.jsonl"), text).unwrap();
  let output = run_cli(root.path(), &["deps", "artifacts.jsonl", "wasm32-unknown-unknown"]);
  assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
  let expected = format!("{target}/fraktor-actor-port/aa/out\n{target}/spin/bb/out\n");
  assert_eq!(String::from_utf8_lossy(&output.stdout), expected);

  let output = run_cli(root.path(), &["deps", "artifacts.jsonl", "thumbv7em-none-eabihf"]);
  assert_eq!(output.status.code(), Some(1));
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert_eq!(stderr.trim(), "artifacts.jsonl: no rlib built for thumbv7em-none-eabihf");
}

/// Runs `xtask wasm run` with a stand-in `node` that prints the given reports and exits with the
/// given codes, and returns the CLI's exit and stderr.
fn run_with_stub(node_exit: i32, browser_exit: i32, chrome: Option<&str>) -> (Option<i32>, String, TempDir) {
  let clean = Report { complete: true, ok: true, timers_closed: true, pumps_drained: true };
  let dir = tempdir().unwrap();
  let root = dir.path().to_path_buf();
  let bin = root.join("bin");
  fs::create_dir(&bin).unwrap();
  // A report an earlier run left in the output directory; a run without Chrome must not read it.
  fs::create_dir(root.join("out")).unwrap();
  fs::write(root.join("out/browser.json"), document("browser", clean, ARTIFACT, 5).to_string()).unwrap();
  fs::write(root.join("node-report.json"), document("node", clean, ARTIFACT, 5).to_string()).unwrap();
  fs::write(root.join("browser-report.json"), document("browser", clean, ARTIFACT, 5).to_string()).unwrap();
  let stub = format!(
    "#!/bin/sh\ncase \"$1\" in\n  */approve.mjs) : > \"$4\" ;;\n  */run-node.mjs) cat {0}/node-report.json; exit {node_exit} ;;\n  \
     */run-browser.mjs) cat {0}/browser-report.json; exit {browser_exit} ;;\nesac\n",
    root.display()
  );
  let node = bin.join("node");
  fs::write(&node, stub).unwrap();
  fs::set_permissions(&node, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
  let path = format!("{}:{}", bin.display(), std::env::var("PATH").unwrap());
  let mut command = Command::new(cli());
  command.args(["wasm", "run", "prototype", "prototype/module.wasm", "out"]).env("PATH", path);
  command.env_remove("GITHUB_STEP_SUMMARY").env_remove("CHROME").current_dir(&root);
  if let Some(chrome) = chrome {
    command.env("CHROME", chrome);
  }
  let output = command.output().unwrap();
  (output.status.code(), String::from_utf8_lossy(&output.stderr).trim().to_string(), dir)
}

/// Agreeing reports from runners that both exit 0 pass, and both reports are kept.
#[test]
fn run_passes_with_agreeing_runners() {
  let (code, stderr, root) = run_with_stub(0, 0, Some("chrome"));
  assert_eq!(code, Some(0), "{stderr}");
  let out = root.path().join("out");
  assert!(out.join("node.json").is_file() && out.join("browser.json").is_file());
}

/// A runner that exits non-zero fails the run, naming both exits, even when the reports agree.
#[test]
fn run_fails_on_a_failing_runner() {
  let (code, stderr, _) = run_with_stub(0, 3, Some("chrome"));
  assert_eq!(code, Some(1), "{stderr}");
  assert_eq!(stderr, "wasm run: run-node.mjs exited with Some(0), run-browser.mjs with Some(3)");
}

/// Without `CHROME` only Node runs: the run names Chrome as not run, keeps the Node report, and
/// fails, so a missing browser never passes quietly.
#[test]
fn run_without_chrome_fails_after_node() {
  let (code, stderr, root) = run_with_stub(0, 0, None);
  assert_eq!(code, Some(1), "{stderr}");
  assert!(stderr.contains("NOT RUN: headless Chrome. CHROME is not set"), "{stderr}");
  assert!(stderr.ends_with("wasm reports: browser-not-run"), "{stderr}");
  let out = root.path().join("out");
  assert!(out.join("node.json").is_file() && !out.join("browser.json").exists());
}
