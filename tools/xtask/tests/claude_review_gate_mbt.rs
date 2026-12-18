// SPDX-License-Identifier: Apache-2.0
// Replays claude_review_gate.qnt through the real `xtask claude-review gate`, which reads the
// event file, the key presence flag, and a stubbed `gh`, as the review workflow's gate step will.
use claude_review_domain::{comment, decide, in_scope, marks, sanitize, Association, Decision, Request, Trigger, BOT, LIMIT};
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
  PromoteAuthor,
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
  let file = match (flag("inScope"), mutant) {
    | (true, Some(Mutant::RenameOut)) => json!({"filename": "docs/moved.rs", "previous_filename": "crates/fraktor-actor/src/lib.rs"}),
    | (true, _) => json!({"filename": "crates/fraktor-actor/src/lib.rs"}),
    | (false, _) => json!({"filename": "docs/guides/a.md"}),
  };
  // Two pages, as `gh api --paginate` prints them.
  fs::write(dir.join("files.json"), format!("[{{\"filename\":\"README.md\"}}][{file}]")).unwrap();
  let marker = format!("<!-- claude-review sha={SHA} -->\nsummary");
  let login = if flag("reviewed") && mutant != Some(Mutant::DropMarker) { "github-actions[bot]" } else { "octocat" };
  fs::write(dir.join("comments.json"), json!([{"user": {"login": login}, "body": marker}]).to_string()).unwrap();
  let trigger = r["trigger"].as_str().unwrap();
  let association = match r["association"].as_str().unwrap() {
    | "CONTRIBUTOR" if mutant == Some(Mutant::PromoteAuthor) => "OWNER",
    | other => other,
  };
  let event = if trigger == "comment" {
    let body = if flag("mentioned") { "please @claude review" } else { "thanks" };
    let pull = if flag("onPullRequest") { json!({"url": "x"}) } else { Value::Null };
    ("issue_comment".to_owned(), json!({"action": "created", "issue": {"number": 42, "pull_request": pull},
      "comment": {"body": body, "author_association": association}}))
  } else {
    ("pull_request".to_owned(), json!({"action": trigger, "pull_request": {"number": 42}}))
  };
  let key = flag("keyPresent") || mutant == Some(Mutant::LeakKey);
  (format!("{}\n{key}", event.0), event.1)
}

fn gate(r: &Value, mutant: Option<Mutant>) -> (String, String) {
  let dir = scratch();
  let root = dir.as_path();
  stub(root);
  let (name_key, event) = world(root, r, mutant);
  let (name, key) = name_key.split_once('\n').unwrap();
  fs::write(root.join("event.json"), event.to_string()).unwrap();
  fs::write(root.join("output"), "").unwrap();
  let out = xtask_cli()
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
    .output()
    .unwrap();
  assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
  let output = fs::read_to_string(root.join("output")).unwrap();
  let get = |key: &str| output.lines().find_map(|l| l.strip_prefix(&format!("{key}="))).unwrap_or_default().to_owned();
  let calls = fs::read_to_string(root.join("calls")).unwrap_or_default();
  if !r["onPullRequest"].as_bool().unwrap() {
    assert_eq!(calls, "", "the gate read a pull request for a comment on an issue");
  }
  if get("run") == "true" {
    assert_eq!((get("number"), get("sha"), get("base")), ("42".into(), SHA.into(), BASE.into()));
    // Only key 1 is registered here, so it leads at every time and the other places are empty.
    let order = (get("order"), get("key_1"), get("key_2"), get("key_3"));
    assert_eq!(order, ("1,none,none".into(), "1".into(), "none".into(), "none".into()), "the gate's try order");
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
    trigger: match r["trigger"].as_str().unwrap() {
      | "opened" => Trigger::Opened,
      | "ready_for_review" => Trigger::ReadyForReview,
      | _ => Trigger::Comment,
    },
    association: match r["association"].as_str().unwrap() {
      | "OWNER" => Association::Owner,
      | "MEMBER" => Association::Member,
      | "COLLABORATOR" => Association::Collaborator,
      | _ => Association::Other,
    },
    key_present: flag("keyPresent"),
    on_pull_request: flag("onPullRequest"),
    mentioned: flag("mentioned"),
    same_repository: flag("sameRepository"),
    in_scope: flag("inScope"),
    reviewed: flag("reviewed"),
  })
  .code()
}

fn replay(mutation: Option<(usize, Mutant)>) -> Result<(), usize> {
  let states: Vec<Value> = serde_json::from_str(include_str!("claude_review_gate.json")).unwrap();
  assert_eq!(states.len(), 13);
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
  for (index, mutant) in
    [(4, Mutant::SpoofSameRepository), (5, Mutant::LeakKey), (2, Mutant::DropMarker), (9, Mutant::PromoteAuthor), (8, Mutant::SpoofSameRepository)]
  {
    assert_eq!(replay(Some((index, mutant))), Err(index));
  }
}

#[test]
fn renamed_scoped_file_keeps_its_review() {
  // Step 0 reviews a scoped change; the same change reported as a rename out of scope must too.
  assert_eq!(replay(Some((0, Mutant::RenameOut))), Ok(()));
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
