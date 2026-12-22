// SPDX-License-Identifier: Apache-2.0
use std::{
  cell::RefCell,
  fs,
  path::{Path, PathBuf},
  process::Command,
  rc::Rc,
  sync::OnceLock,
};

use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;
use serde_json::Value;
use tempfile::{tempdir, TempDir};
use xtask_domain::crate_layout::{guard_verdict, GuardVerdict};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fault {
  AcceptWrongDir,
  SkipStrayPath,
  DropStaleAllowlist,
  IgnoreCountMismatch,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct View {
  action_name:    String,
  member_verdict: String,
  path_verdict:   String,
  ref_verdict:    String,
  passes:         bool,
}

struct Observation {
  view:       View,
  stderr:     String,
  status:     i32,
  raw_stderr: String,
  raw_status: i32,
}

struct Replay {
  observations: Rc<RefCell<Vec<Observation>>>,
  fault:        Option<Fault>,
}

fn cli() -> &'static Path {
  static CLI: OnceLock<PathBuf> = OnceLock::new();
  CLI.get_or_init(|| {
    let output = Command::new(env!("CARGO"))
      .args(["build", "-j2", "--locked", "-p", "xtask", "--bin", "xtask", "--message-format=json"])
      .output()
      .expect("build xtask binary");
    assert!(output.status.success(), "build xtask: {}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8(output.stdout)
      .unwrap()
      .lines()
      .filter_map(|line| serde_json::from_str::<Value>(line).ok())
      .find_map(|row| row["executable"].as_str().map(PathBuf::from))
      .expect("xtask executable")
  })
}

fn write_file(root: &Path, rel: &str, body: &str) {
  let path = root.join(rel);
  fs::create_dir_all(path.parent().unwrap()).unwrap();
  fs::write(path, body).unwrap();
}

fn git_add_all(dir: &Path) {
  let out = Command::new("git").args(["add", "-A"]).current_dir(dir).output().unwrap();
  assert!(out.status.success(), "git add -A: {}", String::from_utf8_lossy(&out.stderr));
}

fn init_repo(dir: &Path, members: &[(&str, &str)], allowlist_entries: &str) {
  let out =
    Command::new("git").args(["init", "-q", "--template=", "--object-format=sha1"]).current_dir(dir).output().unwrap();
  assert!(out.status.success(), "git init: {}", String::from_utf8_lossy(&out.stderr));
  let member_list = members.iter().map(|(_, rel)| format!("\"{rel}\"")).collect::<Vec<_>>().join(", ");
  write_file(dir, "Cargo.toml", &format!("[workspace]\nmembers = [{member_list}]\nresolver = \"2\"\n"));
  for (name, rel) in members {
    write_file(
      dir,
      &format!("{rel}/Cargo.toml"),
      &format!("[package]\nname = \"{name}\"\nversion = \"0.1.0\"\nedition = \"2021\"\n"),
    );
    write_file(dir, &format!("{rel}/src/lib.rs"), "pub fn ok() {}\n");
  }
  write_file(dir, "tools/xtask/old-crate-paths.json", &format!("{{\"entries\":{allowlist_entries}}}\n"));
}

fn prepare_fixture(action: &str) -> TempDir {
  let tmp = tempdir().unwrap();
  let root = tmp.path();
  match action {
    | "init" | "cleanTree" => {
      init_repo(root, &[("fraktor-actor-kernel", "crates/actor/kernel")], "[]");
    },
    | "allowedRef" => {
      init_repo(
        root,
        &[("fraktor-actor-kernel", "crates/actor/kernel")],
        r#"[{"path":"scripts/allowed.sh","category":"test-input","reason":"counted CI script","old_path_lines":1}]"#,
      );
      write_file(root, "scripts/allowed.sh", "# crates/fraktor-actor-kernel/src/lib.rs\n");
    },
    | "wrongMemberDir" => {
      init_repo(root, &[("fraktor-actor-kernel", "crates/actor/wrong-role")], "[]");
    },
    | "invalidPackageName" => {
      init_repo(root, &[("demo-domain", "crates/actor/kernel")], "[]");
    },
    | "strayKnownCrate" => {
      init_repo(root, &[("fraktor-actor-kernel", "crates/actor/kernel")], "[]");
      write_file(root, "crates/fraktor-actor-kernel/specs/extra.qnt", "module extra {}\n");
    },
    | "strayUnknownPath" => {
      init_repo(root, &[("fraktor-actor-kernel", "crates/actor/kernel")], "[]");
      write_file(root, "crates/orphan/notes.md", "stray note\n");
    },
    | "unlistedRef" => {
      init_repo(root, &[("fraktor-actor-kernel", "crates/actor/kernel")], "[]");
      write_file(root, "scripts/stale.sh", "echo crates/fraktor-actor-kernel/src/lib.rs\n");
    },
    | "staleAllowlist" => {
      init_repo(
        root,
        &[("fraktor-actor-kernel", "crates/actor/kernel")],
        r#"[{"path":"docs/cleaned.md","category":"historical","reason":"already cleaned","old_path_lines":1}]"#,
      );
      write_file(root, "docs/cleaned.md", "Updated to crates/actor/kernel/src/lib.rs\n");
    },
    | "countMismatch" => {
      init_repo(
        root,
        &[("fraktor-actor-kernel", "crates/actor/kernel")],
        r#"[{"path":"scripts/counted.sh","category":"test-input","reason":"counted CI script","old_path_lines":1}]"#,
      );
      write_file(
        root,
        "scripts/counted.sh",
        "# crates/fraktor-actor-kernel/src/lib.rs\n# crates/fraktor-actor-kernel/Cargo.toml\n",
      );
    },
    | other => panic!("unexpected action {other}"),
  }
  git_add_all(root);
  tmp
}

fn drops_violation_line(line: &str, fault: Fault) -> bool {
  match fault {
    | Fault::AcceptWrongDir => line.contains("lives at `") && line.contains("; move it to `"),
    | Fault::SkipStrayPath => line.contains("stray tracked path `") && line.contains("; move it to `"),
    | Fault::DropStaleAllowlist => line.contains("stale allowlist entry `"),
    | Fault::IgnoreCountMismatch => line.contains("old crate path line count mismatch"),
  }
}

fn apply_fault(raw_stderr: &str, raw_status: i32, fault: Option<Fault>) -> (String, i32) {
  let Some(fault) = fault else {
    return (raw_stderr.to_owned(), raw_status);
  };
  let kept: Vec<&str> = raw_stderr.lines().filter(|line| !drops_violation_line(line, fault)).collect();
  let remaining_violations = kept.iter().any(|line| !line.trim().is_empty());
  let stderr = if kept.is_empty() { String::new() } else { format!("{}\n", kept.join("\n")) };
  let status = if raw_status == 0 || !remaining_violations { 0 } else { raw_status };
  (stderr, status)
}

fn classify_stderr(stderr: &str) -> (String, String, String) {
  let member_verdict = if stderr.contains("does not match `fraktor-<group>`") {
    "invalid-package-name"
  } else if stderr.contains("lives at `") && stderr.contains("; move it to `") {
    "wrong-directory"
  } else {
    "valid"
  };

  let path_verdict = if stderr.contains("stray tracked path `") && stderr.contains("; move it to `") {
    "stray-with-replacement"
  } else if stderr.contains("stray tracked path `") {
    "stray-unknown"
  } else {
    "in-workspace-member"
  };

  let ref_verdict = if stderr.contains("is not allowlisted") {
    "unlisted-reference"
  } else if stderr.contains("stale allowlist entry `") {
    "stale-allowlist-entry"
  } else if stderr.contains("old crate path line count mismatch") {
    "count-mismatch"
  } else {
    "clean"
  };

  (member_verdict.to_owned(), path_verdict.to_owned(), ref_verdict.to_owned())
}

impl Replay {
  fn observe(&self, action: &str) {
    let fixture = prepare_fixture(action);
    let output =
      Command::new(cli()).args(["src-hygiene", "--root"]).arg(fixture.path()).output().expect("run xtask src-hygiene");
    let raw_status = output.status.code().expect("exit code");
    let raw_stderr = String::from_utf8(output.stderr).expect("utf8 stderr");
    let (stderr, status) = apply_fault(&raw_stderr, raw_status, self.fault);
    let (member_verdict, path_verdict, mut ref_verdict) = classify_stderr(&stderr);
    if action == "allowedRef" && ref_verdict == "clean" {
      ref_verdict = "allowed".to_owned();
    }
    let passes = status == 0;
    let domain_passes = guard_verdict(
      member_verdict == "valid",
      path_verdict == "in-workspace-member",
      ref_verdict != "unlisted-reference",
      ref_verdict != "stale-allowlist-entry",
      ref_verdict != "count-mismatch",
    ) == GuardVerdict::Pass;
    assert_eq!(passes, domain_passes, "{action}: exit status {status} disagreed with stderr:\n{stderr}");
    let view = View { action_name: action.to_owned(), member_verdict, path_verdict, ref_verdict, passes };
    self.observations.borrow_mut().push(Observation { view, stderr, status, raw_stderr, raw_status });
  }
}

impl State<Replay> for View {
  fn from_driver(driver: &Replay) -> Result<Self> {
    Ok(driver.observations.borrow().last().unwrap().view.clone())
  }
}

impl Driver for Replay {
  type State = View;

  fn step(&mut self, step: &Step) -> Result<()> {
    self.observe(&step.action_taken);
    Ok(())
  }
}

fn replay(fault: Option<Fault>) -> (Result<()>, Rc<RefCell<Vec<Observation>>>) {
  let driver = Replay { observations: Rc::default(), fault };
  let observations = Rc::clone(&driver.observations);
  let result = run_test(driver, Config {
    test_name:  format!("crate layout guard {fault:?}"),
    gen_config: RunConfig {
      spec:        "specs/crate_layout.qnt".into(),
      main:        None,
      init:        None,
      step:        Some("replayStep".into()),
      max_samples: Some(1),
      max_steps:   Some(9),
      seed:        "0x2183".into(),
    },
  });
  (result, observations)
}

#[test]
fn replays_crate_layout_guard() {
  let (result, observations) = replay(None);
  result.unwrap();
  let observations = observations.borrow();
  assert_eq!(observations.len(), 10, "init plus all 9 crate-layout actions must replay");
  assert_eq!(observations[2].view.action_name, "wrongMemberDir");
  assert!(observations[2].stderr.contains("crates/actor/kernel"), "wrongMemberDir must name new dir");
  assert_eq!(observations[4].view.action_name, "strayKnownCrate");
  assert!(observations[4].stderr.contains("crates/actor/kernel/specs/extra.qnt"), "strayKnownCrate must name new path");
  assert_eq!(observations[6].view.action_name, "unlistedRef");
  assert!(observations[6].stderr.contains("scripts/stale.sh"), "unlistedRef must name offending file");
  assert_eq!(observations[7].view.action_name, "staleAllowlist");
  assert!(observations[7].stderr.contains("docs/cleaned.md"), "staleAllowlist must name stale entry");
  assert_eq!(observations[8].view.action_name, "countMismatch");
  assert!(
    observations[8].stderr.contains("found 2 line(s)") && observations[8].stderr.contains("expects 1"),
    "countMismatch must name both counts: {}",
    observations[8].stderr
  );
}

#[test]
fn rejects_wrong_member_dir_accepted() {
  let (result, observations) = replay(Some(Fault::AcceptWrongDir));
  let error = result.expect_err("step 2 wrongMemberDir must detect accepted flat member dir");
  assert!(error.to_string().contains("State invariant failed"), "step 2 wrongMemberDir: {error:#}");
  let observations = observations.borrow();
  assert_eq!(observations.len(), 3, "first divergence must occur at step 2 wrongMemberDir");
  let obs = &observations[2];
  assert_eq!(obs.raw_status, 1, "real command must reject wrongMemberDir before fault");
  assert!(
    obs.raw_stderr.contains("lives at `crates/actor/wrong-role`; move it to `crates/actor/kernel`"),
    "real command must name wrongMemberDir violation: {}",
    obs.raw_stderr
  );
  assert_eq!(obs.view.action_name, "wrongMemberDir");
  assert_eq!(obs.view.member_verdict, "valid");
  assert!(obs.view.passes, "faulty run exited {} instead of failing wrongMemberDir", obs.status);
}

#[test]
fn rejects_stray_path_accepted() {
  let (result, observations) = replay(Some(Fault::SkipStrayPath));
  let error = result.expect_err("step 4 strayKnownCrate must detect accepted stray file");
  assert!(error.to_string().contains("State invariant failed"), "step 4 strayKnownCrate: {error:#}");
  let observations = observations.borrow();
  assert_eq!(observations.len(), 5, "first divergence must occur at step 4 strayKnownCrate");
  let obs = &observations[4];
  assert_eq!(obs.raw_status, 1, "real command must reject strayKnownCrate before fault");
  assert!(
    obs.raw_stderr.contains("stray tracked path `") && obs.raw_stderr.contains("crates/actor/kernel/specs/extra.qnt"),
    "real command must name strayKnownCrate violation: {}",
    obs.raw_stderr
  );
  assert_eq!(obs.view.action_name, "strayKnownCrate");
  assert_eq!(obs.view.path_verdict, "in-workspace-member");
  assert!(obs.view.passes, "faulty run exited {} instead of failing strayKnownCrate", obs.status);
}

#[test]
fn rejects_stale_allowlist_accepted() {
  let (result, observations) = replay(Some(Fault::DropStaleAllowlist));
  let error = result.expect_err("step 7 staleAllowlist must detect accepted stale allowlist entry");
  assert!(error.to_string().contains("State invariant failed"), "step 7 staleAllowlist: {error:#}");
  let observations = observations.borrow();
  assert_eq!(observations.len(), 8, "first divergence must occur at step 7 staleAllowlist");
  let obs = &observations[7];
  assert_eq!(obs.raw_status, 1, "real command must reject staleAllowlist before fault");
  assert!(
    obs.raw_stderr.contains("stale allowlist entry `docs/cleaned.md`"),
    "real command must name staleAllowlist violation: {}",
    obs.raw_stderr
  );
  assert_eq!(obs.view.action_name, "staleAllowlist");
  assert_eq!(obs.view.ref_verdict, "clean");
  assert!(obs.view.passes, "faulty run exited {} instead of failing staleAllowlist", obs.status);
}

#[test]
fn rejects_count_mismatch_accepted() {
  let (result, observations) = replay(Some(Fault::IgnoreCountMismatch));
  let error = result.expect_err("step 8 countMismatch must detect accepted line-count drift");
  assert!(error.to_string().contains("State invariant failed"), "step 8 countMismatch: {error:#}");
  let observations = observations.borrow();
  assert_eq!(observations.len(), 9, "first divergence must occur at step 8 countMismatch");
  let obs = &observations[8];
  assert_eq!(obs.raw_status, 1, "real command must reject countMismatch before fault");
  assert!(
    obs.raw_stderr.contains("old crate path line count mismatch")
      && obs.raw_stderr.contains("found 2 line(s)")
      && obs.raw_stderr.contains("expects 1"),
    "real command must name countMismatch violation: {}",
    obs.raw_stderr
  );
  assert_eq!(obs.view.action_name, "countMismatch");
  assert_eq!(obs.view.ref_verdict, "clean");
  assert!(obs.view.passes, "faulty run exited {} instead of failing countMismatch", obs.status);
}
