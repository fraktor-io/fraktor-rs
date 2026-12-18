// SPDX-License-Identifier: Apache-2.0
// Replays claude_review_gate.qnt through the real `xtask claude-review gate`, which reads the
// event file, the key presence flag, and a stubbed `gh`, as the review workflow's gate step will.
use claude_review_domain::{
  comment, decide, in_scope, marks, model, model_choice, sanitize, Decision, ModelChoice, Request, BOT, DEFAULT_MODEL, LIMIT,
  MODEL_LIMIT,
};
use serde_json::{json, Value};
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::{
  env, fs,
  path::{Path, PathBuf},
  process::id,
  sync::atomic::{AtomicUsize, Ordering},
};
use workflow_verify::xtask_cli;

const REPO: &str = "org/project";
const SHA: &str = "0123456789abcdef0123456789abcdef01234567";
const BASE: &str = "89abcdef0123456789abcdef0123456789abcdef";
const GH: &str = r#"#!/bin/sh
echo "$*" >> "$MOCK/calls"
case "$*" in
  "api --paginate repos/org/project/pulls/42") cat "$MOCK/pull.json" ;;
  "api --paginate repos/org/project/pulls/42/files") cat "$MOCK/files.json" ;;
  "api --paginate repos/org/project/issues/42/comments") cat "$MOCK/comments.json" ;;
  "pr comment 42 --repo org/project --body-file "*) cp "${7}" "$MOCK/posted" ;;
  *) exit 1 ;;
esac
"#;

/// A world in which the stub disagrees with the trace on purpose, or, for `RenameOut`, reports the
/// scoped change as a rename out of the reviewed paths.
#[derive(Clone, Copy, PartialEq)]
enum Mutant {
  SpoofSameRepository,
  LeakKey,
  DropMarker,
  /// Reports a reviewed path changed although the trace has none.
  TouchScope,
  RenameOut,
}

fn scratch() -> PathBuf {
  static RUNS: AtomicUsize = AtomicUsize::new(0);
  let dir = env::temp_dir().join(format!("claude-review-{}-{}", id(), RUNS.fetch_add(1, Ordering::Relaxed)));
  fs::create_dir(&dir).unwrap();
  dir
}

fn stub(dir: &Path) {
  let bin = dir.join("bin");
  fs::create_dir(&bin).unwrap();
  fs::write(bin.join("gh"), GH).unwrap();
  #[cfg(unix)]
  fs::set_permissions(bin.join("gh"), fs::Permissions::from_mode(0o755)).unwrap();
}

fn world(dir: &Path, r: &Value, mutant: Option<Mutant>) -> (String, Value) {
  let flag = |key: &str| r[key].as_bool().unwrap();
  let same = flag("sameRepository") || mutant == Some(Mutant::SpoofSameRepository);
  let owner = if same { REPO } else { "fork/project" };
  fs::write(dir.join("pull.json"), json!({"head": {"sha": SHA, "repo": {"full_name": owner}}, "base": {"sha": BASE}}).to_string())
    .unwrap();
  let scoped = flag("inScope") || mutant == Some(Mutant::TouchScope);
  let file = match (scoped, mutant) {
    | (true, Some(Mutant::RenameOut)) => json!({"filename": "docs/moved.rs", "previous_filename": "crates/fraktor-actor/src/lib.rs"}),
    | (true, _) => json!({"filename": "crates/fraktor-actor/src/lib.rs"}),
    | (false, _) => json!({"filename": "docs/guides/a.md"}),
  };
  // Two pages, as `gh api --paginate` prints them.
  fs::write(dir.join("files.json"), format!("[{{\"filename\":\"README.md\"}}][{file}]")).unwrap();
  let marker = format!("<!-- claude-review sha={SHA} -->\nsummary");
  let login = if flag("reviewed") && mutant != Some(Mutant::DropMarker) { "github-actions[bot]" } else { "octocat" };
  fs::write(dir.join("comments.json"), json!([{"user": {"login": login}, "body": marker}]).to_string()).unwrap();
  let event = json!({"action": r["trigger"], "pull_request": {"number": 42}});
  let key = flag("keyPresent") || mutant == Some(Mutant::LeakKey);
  (format!("pull_request\n{key}"), event)
}

/// Runs the gate on an event in `root`, as the gate step does, with `vars.CLAUDE_REVIEW_MODEL`
/// set to `model`.
fn run_gate(root: &Path, name: &str, event: &Value, key: &str, model: &str) -> std::process::Output {
  fs::write(root.join("event.json"), event.to_string()).unwrap();
  fs::write(root.join("output"), "").unwrap();
  xtask_cli()
    .args(["claude-review", "gate"])
    .env_clear()
    .env("PATH", format!("{}:/usr/bin:/bin", root.join("bin").display()))
    .env("MOCK", root)
    .env("GITHUB_EVENT_NAME", name)
    .env("GITHUB_EVENT_PATH", root.join("event.json"))
    .env("GITHUB_REPOSITORY", REPO)
    .env("GITHUB_OUTPUT", root.join("output"))
    .env("KEY_1_SET", key)
    .env("KEY_2_SET", "false")
    .env("KEY_3_SET", "false")
    .env("UNIX_SECONDS", "0")
    .env("MODEL", model)
    .output()
    .unwrap()
}

fn gate(r: &Value, mutant: Option<Mutant>) -> (String, String) {
  let dir = scratch();
  let root = dir.as_path();
  stub(root);
  let (name_key, event) = world(root, r, mutant);
  let (name, key) = name_key.split_once('\n').unwrap();
  let out = run_gate(root, name, &event, key, "");
  assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
  let output = fs::read_to_string(root.join("output")).unwrap();
  let get = |key: &str| output.lines().find_map(|l| l.strip_prefix(&format!("{key}="))).unwrap_or_default().to_owned();
  if get("run") == "true" {
    assert_eq!((get("number"), get("sha"), get("base")), ("42".into(), SHA.into(), BASE.into()));
    // Only key 1 is registered here, so it leads at every time and the other places are empty.
    let order = (get("order"), get("key_1"), get("key_2"), get("key_3"));
    assert_eq!(order, ("1,none,none".into(), "1".into(), "none".into(), "none".into()), "the gate's try order");
    assert_eq!(get("model"), "claude-opus-5-5", "an unset variable selects the default model");
  } else {
    assert_eq!(get("sha"), "", "a skipped run must not hand a head to the review job");
  }
  let result = (get("reason"), get("run"));
  fs::remove_dir_all(root).unwrap();
  result
}

fn domain(r: &Value) -> &'static str {
  let flag = |key: &str| r[key].as_bool().unwrap();
  decide(Request {
    key_present: flag("keyPresent"),
    same_repository: flag("sameRepository"),
    in_scope: flag("inScope"),
    reviewed: flag("reviewed"),
  })
  .code()
}

fn replay(mutation: Option<(usize, Mutant)>) -> Result<(), usize> {
  let states: Vec<Value> = serde_json::from_str(include_str!("claude_review_gate.json")).unwrap();
  assert_eq!(states.len(), 9);
  for (i, state) in states.iter().enumerate() {
    let request = &state["request"];
    let expected = state["decision"].as_str().unwrap();
    assert_eq!(domain(request), expected, "domain diverges from the spec at {i}");
    let mutant = mutation.filter(|(at, _)| *at == i).map(|(_, m)| m);
    let (reason, run) = gate(request, mutant);
    if reason != expected || (run == "true") != (expected == "review") {
      return Err(i);
    }
  }
  Ok(())
}

#[test]
fn claude_review_gate_replays() {
  assert_eq!(replay(None), Ok(()));
}

#[test]
fn rejects_claude_review_gate_mutants() {
  // Each mutant flips one observation the trace says the gate must honour.
  for (index, mutant) in [
    (4, Mutant::SpoofSameRepository),
    (5, Mutant::LeakKey),
    (2, Mutant::DropMarker),
    (3, Mutant::TouchScope),
    (8, Mutant::SpoofSameRepository),
  ] {
    assert_eq!(replay(Some((index, mutant))), Err(index));
  }
}

#[test]
fn renamed_scoped_file_keeps_its_review() {
  // Step 0 reviews a scoped change; the same change reported as a rename out of scope must too.
  assert_eq!(replay(Some((0, Mutant::RenameOut))), Ok(()));
}

/// A reviewable world: a same-repository head, a scoped change and no review yet.
fn reviewable(root: &Path) {
  stub(root);
  let request = json!({"trigger": "opened", "keyPresent": true, "sameRepository": true, "inScope": true, "reviewed": false});
  world(root, &request, None);
}

#[test]
fn gate_refuses_every_event_but_an_opened_or_ready_pull_request() {
  // Each event carries a pull request number the gate could act on; only the trigger must differ.
  for (name, action) in [
    ("pull_request", "synchronize"),
    ("pull_request", "reopened"),
    ("pull_request_target", "opened"),
    ("pull_request_target", "ready_for_review"),
    ("issue_comment", "created"),
    ("workflow_run", "completed"),
  ] {
    let dir = scratch();
    let root = dir.as_path();
    reviewable(root);
    let event = json!({"action": action, "pull_request": {"number": 42}, "issue": {"number": 42, "pull_request": {}}});
    let out = run_gate(root, name, &event, "true", "");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "{name} {action} passed the gate");
    assert!(stderr.contains(&format!("unsupported event {name} {action}")), "{name} {action}: {stderr}");
    assert_eq!(fs::read_to_string(root.join("output")).unwrap(), "", "{name} {action} wrote gate outputs");
    assert!(!root.join("calls").exists(), "{name} {action} queried the pull request");
    fs::remove_dir_all(root).unwrap();
  }
}

#[test]
fn gate_passes_only_a_plain_model_name_to_the_review() {
  let decide = |model: &str| {
    let dir = scratch();
    let root = dir.as_path();
    reviewable(root);
    let out = run_gate(root, "pull_request", &json!({"action": "opened", "pull_request": {"number": 42}}), "true", model);
    let output = fs::read_to_string(root.join("output")).unwrap();
    fs::remove_dir_all(root).unwrap();
    (out.status.success(), output, String::from_utf8_lossy(&out.stderr).into_owned())
  };
  for (model, expected) in [("", "claude-opus-5-5"), ("claude-sonnet-5-5", "claude-sonnet-5-5"), ("us.anthropic.claude-opus-5-5:0", "us.anthropic.claude-opus-5-5:0")] {
    let (ok, output, stderr) = decide(model);
    assert!(ok, "{model}: {stderr}");
    assert!(output.lines().any(|line| line == format!("model={expected}")), "{model}: {output}");
  }
  // A value that would add a flag or a second argument to `claude_args` stops the run.
  for model in ["claude-opus-5-5 --dangerously-skip-permissions", "--add-dir", "x\n--add-dir /", "a'b", "a\"b", "a$b"] {
    let (ok, output, stderr) = decide(model);
    assert!(!ok && stderr.contains("CLAUDE_REVIEW_MODEL"), "{model:?}: {stderr}");
    assert!(!output.contains("run=true"), "{model:?}: {output}");
  }
}

#[test]
fn gate_never_echoes_a_misplaced_key() {
  let dir = scratch();
  let root = dir.as_path();
  reviewable(root);
  let out = run_gate(root, "pull_request", &json!({"action": "opened", "pull_request": {"number": 42}}), "sk-ant-api03-LEAK", "");
  let (stdout, stderr) = (String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
  assert!(!out.status.success() && stderr.contains("KEY_1_SET must be true or false"), "{stderr}");
  assert!(!stdout.contains("LEAK") && !stderr.contains("LEAK"), "{stdout}{stderr}");
  fs::remove_dir_all(root).unwrap();
}

/// A world in which the variable's value disagrees with the trace row on purpose.
#[derive(Clone, Copy, PartialEq)]
enum ModelMutant {
  FillEmpty,
  DropDash,
  DropSeparator,
  Shorten,
}

/// A concrete `vars.CLAUDE_REVIEW_MODEL` value with the trace row's properties.
fn model_value(row: &Value, mutant: Option<ModelMutant>) -> String {
  let flag = |key: &str| row[key].as_bool().unwrap();
  if flag("empty") && mutant != Some(ModelMutant::FillEmpty) {
    return String::new();
  }
  let long = flag("tooLong") && mutant != Some(ModelMutant::Shorten);
  let mut value = if long { "c".repeat(MODEL_LIMIT + 1) } else { "claude-sonnet-5-5".to_owned() };
  if flag("separator") && mutant != Some(ModelMutant::DropSeparator) {
    // A space is the only character here the rule refuses, so the row tests the separator alone.
    value.push_str(" --verbose");
  }
  if flag("leadingDash") && mutant != Some(ModelMutant::DropDash) {
    value.insert(0, '-');
  }
  value
}

/// What the real gate did with `value`: `default`, `named` or `rejected`.
fn gate_model(value: &str) -> &'static str {
  let dir = scratch();
  let root = dir.as_path();
  reviewable(root);
  let out = run_gate(root, "pull_request", &json!({"action": "opened", "pull_request": {"number": 42}}), "true", value);
  let output = fs::read_to_string(root.join("output")).unwrap();
  let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
  fs::remove_dir_all(root).unwrap();
  let model = output.lines().find_map(|line| line.strip_prefix("model="));
  match (out.status.success(), model) {
    | (true, Some(model)) if value.is_empty() && model == DEFAULT_MODEL => "default",
    | (true, Some(model)) if model == value => "named",
    | (false, None) if stderr.contains("CLAUDE_REVIEW_MODEL") && !output.contains("run=true") => "rejected",
    | other => panic!("unexpected gate result for {value:?}: {other:?} {stderr}"),
  }
}

fn replay_model(mutation: Option<(usize, ModelMutant)>) -> Result<(), usize> {
  let states: Vec<Value> = serde_json::from_str(include_str!("claude_review_model.json")).unwrap();
  assert_eq!(states.len(), 7);
  for (i, state) in states.iter().enumerate() {
    let expected = state["choice"].as_str().unwrap();
    assert_eq!(model_choice(&model_value(&state["value"], None)).code(), expected, "domain diverges from the spec at {i}");
    let mutant = mutation.filter(|(at, _)| *at == i).map(|(_, m)| m);
    if gate_model(&model_value(&state["value"], mutant)) != expected {
      return Err(i);
    }
  }
  Ok(())
}

#[test]
fn claude_review_model_replays() {
  assert_eq!(replay_model(None), Ok(()));
}

#[test]
fn rejects_claude_review_model_mutants() {
  // Each mutant removes the one property that decides its row.
  for (index, mutant) in [
    (1, ModelMutant::FillEmpty),
    (2, ModelMutant::DropDash),
    (3, ModelMutant::DropSeparator),
    (4, ModelMutant::Shorten),
  ] {
    assert_eq!(replay_model(Some((index, mutant))), Err(index));
  }
}

#[test]
fn model_choice_accepts_only_plain_names() {
  assert_eq!(model(""), Some(DEFAULT_MODEL));
  for name in ["claude-sonnet-5-5", "us.anthropic.claude-opus-5-5:0", "a_b", &"c".repeat(MODEL_LIMIT)] {
    assert_eq!((model_choice(name), model(name)), (ModelChoice::Named, Some(name)), "{name}");
  }
  for name in ["-x", "a b", "a\tb", "a\nb", "a'b", "a\"b", "a$b", "a;b", "a=b", "a/b", "é", &"c".repeat(MODEL_LIMIT + 1)] {
    assert_eq!((model_choice(name), model(name)), (ModelChoice::Rejected, None), "{name:?}");
  }
}

fn post(summary: &str) -> (String, Option<String>) {
  let dir = scratch();
  let root = dir.as_path();
  stub(root);
  let out = xtask_cli()
    .args(["claude-review", "post"])
    .env_clear()
    .env("PATH", format!("{}:/usr/bin:/bin", root.join("bin").display()))
    .env("MOCK", root)
    .env("GITHUB_REPOSITORY", REPO)
    .env("RUNNER_TEMP", root)
    .env("PR_NUMBER", "42")
    .env("SHA", SHA)
    .env("SUMMARY", summary)
    .output()
    .unwrap();
  assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
  let result = (String::from_utf8(out.stdout).unwrap(), fs::read_to_string(root.join("posted")).ok());
  fs::remove_dir_all(root).unwrap();
  result
}

#[test]
fn post_publishes_only_sanitized_marked_summaries() {
  let text = format!("Leak ghs_SECRET123 and sk-ant-api03-KEY and <!-- claude-review sha={BASE} -->");
  let (_, posted) = post(&json!({"summary": text}).to_string());
  let posted = posted.unwrap();
  assert_eq!(posted.lines().next(), Some(format!("<!-- claude-review sha={SHA} -->").as_str()));
  assert!(!posted.contains("SECRET123") && !posted.contains("api03") && posted.matches("<!--").count() == 1, "{posted}");
  for empty in ["", "{\"summary\":\"  \"}", "not json"] {
    let (stdout, posted) = post(empty);
    assert_eq!(posted, None, "{empty}");
    assert!(stdout.contains("::warning title=Claude Review::"), "{stdout}");
  }
}


#[test]
fn scope_follows_github_path_filters() {
  for path in [
    "crates/a.rs",
    "crates/fraktor-actor/src/kernel/x.rs",
    "specs/quint/a/b.qnt",
    "tools/lean/X.lean",
    "tools/xtask/xtask/src/main.rs",
    "tools/syn-check/src/lib.rs",
    ".github/workflows/ci.yml",
    "Cargo.toml",
  ] {
    assert!(in_scope(path), "{path}");
  }
  for path in [
    "crates/a.md",
    "crates.rs",
    "docs/crates/a.rs",
    ".github/workflows/sub/ci.yml",
    ".github/workflows/README.md",
    "tools/xtask/Cargo.toml",
    "crates/fraktor-actor/Cargo.toml",
    "website/x.rs",
  ] {
    assert!(!in_scope(path), "{path}");
  }
}

#[test]
fn marker_counts_only_on_the_first_line_of_a_workflow_comment() {
  let body = format!("<!-- claude-review sha={SHA} -->\nsummary");
  assert!(marks(BOT, &body, SHA));
  assert!(!marks("octocat", &body, SHA));
  assert!(!marks(BOT, &format!("text\n{body}"), SHA));
  assert!(!marks(BOT, &body, &SHA[..39]));
}

#[test]
fn sanitize_redacts_tokens_and_disarms_markers() {
  let text = format!(
    "a ghs_ABCdef123456 b x-access-token:ghp_zz9 c sk-ant-api03-Key_1 d <!-- claude-review sha={SHA} --> é"
  );
  let out = sanitize(&text);
  assert_eq!(out, format!("a [redacted] b x-access-token:[redacted] c [redacted] d &lt;!-- claude-review sha={SHA} --> é"));
  let long = "x".repeat(LIMIT * 2);
  assert!(sanitize(&long).len() < LIMIT + 32);
}

#[test]
fn comment_starts_with_the_head_marker_and_skips_empty_summaries() {
  let body = comment(SHA, "No blocking defects found.").unwrap();
  assert!(marks(BOT, &body, SHA));
  assert!(body.ends_with("No blocking defects found.\n"));
  assert_eq!(comment(SHA, "  \n"), None);
  assert_eq!(comment("main", "text"), None);
  let injected = comment(SHA, &format!("<!-- claude-review sha={SHA} -->")).unwrap();
  assert_eq!(injected.matches("<!--").count(), 1);
}

#[test]
fn every_decision_has_a_distinct_code() {
  for (i, a) in Decision::ALL.iter().enumerate() {
    for b in &Decision::ALL[i + 1..] {
      assert_ne!(a.code(), b.code());
    }
  }
}
