// SPDX-License-Identifier: Apache-2.0
//! `xtask qnt-spec-lint` on repositories on disk: the ratchet, the base, what a run prints, and
//! that the templates of docs/design/spec-kind.md pass `xtask spec-kind` too (#3000).

use std::{
  env, fs,
  path::PathBuf,
  process::{id, Command, Output},
  sync::atomic::{AtomicU64, Ordering},
};

use workflow_verify::xtask_cli;

const LOCK: &str = "docs/verification/spec-version-legacy.lock";
const OLD: &str = "crates/actor/kernel/specs/old.qnt";
const OLDER: &str = "crates/actor/kernel/specs/older.qnt";
const RULES: &str = "crates/actor/kernel/specs/boundary/task_slot_boundary.qnt";
const MODEL: &str = "crates/actor/kernel/specs/impl/task_slot_impl.qnt";
const API: &str = "crates/actor/kernel/specs/interface/cancellable_once_contract.qnt";
const DOCUMENT: &str = include_str!("../../../docs/design/spec-kind.md");
const LEGACY: &str = "// spec-kind: impl\nmodule old {}\n";
static TREES: AtomicU64 = AtomicU64::new(0);

/// A git repository in a directory of its own, which goes with it.
struct Repository(PathBuf);

impl Drop for Repository {
  fn drop(&mut self) {
    if let Err(err) = fs::remove_dir_all(&self.0) {
      eprintln!("{}: {err}", self.0.display());
    }
  }
}

impl Repository {
  /// `main` has two older specs and the ratchet with both.
  fn new() -> Self {
    let tree = Self(env::temp_dir().join(format!("qnt-spec-lint-{}-{}", id(), TREES.fetch_add(1, Ordering::Relaxed))));
    fs::create_dir_all(&tree.0).unwrap();
    for (name, dir) in [("fraktor-actor", "crates/actor/bundle"), ("fraktor-actor-kernel", "crates/actor/kernel")] {
      let manifest = format!("[package]\nname = \"{name}\"\nversion = \"0.1.0\"\nedition = \"2021\"\n");
      tree.write(&format!("{dir}/Cargo.toml"), &manifest);
      tree.write(&format!("{dir}/src/lib.rs"), "");
    }
    tree.write("Cargo.toml", "[workspace]\nmembers = [\"crates/actor/*\"]\nresolver = \"2\"\n");
    tree.write(
      "tools/pekko-source/pekko-baseline.env",
      "PEKKO_BASELINE_TAG=v2.0.0\nPEKKO_BASELINE_COMMIT=9fbd2283b1cf701c90a1223bf621942c191db61f\n",
    );
    for directory in ["mbt-replays", "quint-verify", "docs/pekko-differences"] {
      fs::create_dir_all(tree.0.join(directory)).unwrap();
    }
    tree.write(OLD, LEGACY);
    tree.write(OLDER, "// spec-kind: impl\n// spec-version: 0.1.4\nmodule older {}\n");
    tree.write(LOCK, &format!("# A comment.\n{OLD}\n{OLDER}\n"));
    tree.git(&["init", "-q", "-b", "main"]);
    tree.git(&["add", "-A"]);
    tree.git(&["commit", "-q", "-m", "base"]);
    tree
  }

  fn write(&self, path: &str, text: &str) {
    let file = self.0.join(path);
    fs::create_dir_all(file.parent().unwrap()).unwrap();
    fs::write(file, text).unwrap();
  }

  fn remove(&self, path: &str) {
    fs::remove_file(self.0.join(path)).unwrap();
  }

  fn git(&self, args: &[&str]) {
    let output = Command::new("git")
      .current_dir(&self.0)
      .env("GIT_CONFIG_GLOBAL", "/dev/null")
      .env("GIT_CONFIG_NOSYSTEM", "1")
      .env_remove("GIT_DIR")
      .env_remove("GIT_WORK_TREE")
      .env_remove("GIT_INDEX_FILE")
      .args(["-c", "user.name=test", "-c", "user.email=test@example.invalid", "-c", "commit.gpgsign=false"])
      .args(args)
      .output()
      .unwrap();
    assert!(output.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&output.stderr));
  }

  fn run(&self, args: &[&str], in_ci: bool) -> Run {
    let mut command = xtask_cli();
    command.current_dir(&self.0).args(args);
    for name in ["GITHUB_ACTIONS", "GITHUB_EVENT_NAME", "MBT_BASE_SHA"] {
      command.env_remove(name);
    }
    if in_ci {
      command.env("GITHUB_ACTIONS", "true");
    }
    Run::of(command.output().unwrap())
  }

  fn lint(&self) -> Run {
    self.run(&["qnt-spec-lint", "."], false)
  }
}

struct Run {
  code:   Option<i32>,
  stdout: String,
  stderr: String,
}

impl Run {
  fn of(output: Output) -> Self {
    Self {
      code:   output.status.code(),
      stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
      stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
    }
  }

  /// The error lines without their messages, `<file>:<line>: error[<rule>]`.
  fn errors(&self) -> Vec<&str> {
    self
      .stderr
      .lines()
      .filter_map(|line| line.split_once("]: ").map(|(at, _)| at))
      .filter(|at| at.contains(": error["))
      .collect()
  }

  fn starting(&self, start: &str) -> usize {
    self.stderr.lines().chain(self.stdout.lines()).filter(|line| line.starts_with(start)).count()
  }

  #[track_caller]
  fn fails_with(&self, errors: &[&str]) {
    assert_eq!(self.code, Some(1), "{}", self.stderr);
    assert_eq!(self.errors(), errors, "{}", self.stderr);
  }

  #[track_caller]
  fn passes(&self) {
    assert_eq!((self.code, self.errors()), (Some(0), vec![]), "{}", self.stderr);
  }
}

fn template(path: &str) -> &'static str {
  let (_, rest) = DOCUMENT.split_once(&format!("`{path}`:\n\n```quint\n")).unwrap();
  rest.split_once("```\n").unwrap().0
}

#[test]
fn every_row_has_a_warning_of_its_own() {
  let tree = Repository::new();
  for args in [&["qnt-spec-lint", "."][..], &["qnt-spec-lint"][..]] {
    let run = tree.run(args, false);
    run.passes();
    for (path, version) in [(OLD, "no version"), (OLDER, "0.1.4")] {
      assert_eq!(run.starting(&format!("warning[qnt-spec-lint/legacy-version]: {path}: declares {version}; ")), 1);
    }
    assert_eq!(run.starting("::warning"), 0, "{}", run.stdout);
    assert_eq!(run.stdout, "qnt-spec-lint: ok (2 specs, 2 of them legacy)\n");
  }
  let run = tree.run(&["qnt-spec-lint", "."], true);
  run.passes();
  assert_eq!(run.starting("warning[qnt-spec-lint/legacy-version]: "), 2);
  for path in [OLD, OLDER] {
    assert_eq!(run.starting(&format!("::warning file={path},line=1,title=qnt-spec-lint/legacy-version::{path}: ")), 1);
  }
}

#[test]
fn warnings_stay_when_the_run_fails() {
  let tree = Repository::new();
  tree.write("crates/actor/kernel/specs/new.qnt", LEGACY);
  let run = tree.run(&["qnt-spec-lint", "."], true);
  run.fails_with(&["crates/actor/kernel/specs/new.qnt:1: error[qnt-spec-lint/spec-version"]);
  assert_eq!(run.starting("warning[qnt-spec-lint/legacy-version]: "), 2);
  assert_eq!(run.starting("::warning file="), 2);
  assert_eq!(run.starting("  help: write `// spec-version: 0.2.0` on line 3"), 1, "{}", run.stderr);
}

#[test]
fn a_new_older_spec_gets_no_row() {
  let tree = Repository::new();
  let new = "crates/actor/kernel/specs/new.qnt";
  tree.write(new, "// spec-kind: impl\n// spec-version: 0.1.0\nmodule new {}\n");
  tree.lint().fails_with(&[&format!("{new}:2: error[qnt-spec-lint/spec-version")]);
  tree.write(LOCK, &format!("{new}\n{OLD}\n{OLDER}\n"));
  tree.lint().fails_with(&[&format!("{LOCK}:1: error[qnt-spec-lint/ratchet-growth")]);
  // Without a note a spec that moves is new at its new path, and a tool has no exemption.
  tree.remove(new);
  tree.remove(OLD);
  let moved = "tools/demo/specs/old.qnt";
  tree.write(moved, LEGACY);
  tree.write(LOCK, &format!("{OLDER}\n{moved}\n"));
  tree.lint().fails_with(&[&format!("{LOCK}:2: error[qnt-spec-lint/ratchet-growth")]);
  // Once `main` has the row it stands.
  tree.git(&["add", "-A"]);
  tree.git(&["commit", "-q", "-m", "moved"]);
  tree.lint().passes();
}

const MOVED: &str = "crates/actor/kernel/specs/impl/old_impl.qnt";

/// The ratchet after `OLD` moved to `MOVED`, with a note.
fn moved_rows(source: &str) -> String {
  format!("{MOVED}  # moved from {source}\n{OLDER}\n")
}

#[test]
fn a_spec_that_moves_unchanged_takes_its_row_along() {
  let tree = Repository::new();
  fs::create_dir_all(tree.0.join("crates/actor/kernel/specs/impl")).unwrap();
  tree.git(&["mv", OLD, MOVED]);
  tree.write(LOCK, &moved_rows(OLD));
  let run = tree.lint();
  run.passes();
  assert_eq!(run.starting(&format!("warning[qnt-spec-lint/legacy-version]: {MOVED}: ")), 1);
  assert_eq!(run.stdout, "qnt-spec-lint: ok (2 specs, 2 of them legacy)\n");
  // The note may stay once `main` has the row, and the spec may move again.
  tree.git(&["add", "-A"]);
  tree.git(&["commit", "-q", "-m", "moved"]);
  tree.lint().passes();
  let again = "crates/actor/kernel/specs/impl/again_impl.qnt";
  tree.git(&["mv", MOVED, again]);
  tree.write(LOCK, &format!("{again}  # moved from {MOVED}\n{OLDER}\n"));
  tree.lint().passes();
}

#[test]
fn a_move_that_changes_the_spec_gets_no_row() {
  let tree = Repository::new();
  tree.remove(OLD);
  tree.write(MOVED, &format!("{LEGACY}// One more line.\n"));
  tree.write(LOCK, &moved_rows(OLD));
  let run = tree.lint();
  run.fails_with(&[&format!("{LOCK}:1: error[qnt-spec-lint/ratchet-growth")]);
  let reason = format!("`{MOVED}` is no pure move: its text is not the one of `{OLD}` in the base\n");
  assert!(run.stderr.contains(&reason), "{}", run.stderr);
}

#[test]
fn a_move_needs_a_row_of_the_base_that_goes() {
  let tree = Repository::new();
  let growth = |line: usize| format!("{LOCK}:{line}: error[qnt-spec-lint/ratchet-growth");
  let fails = |rows: &str, errors: &[&str], reason: &str| {
    tree.write(LOCK, rows);
    let run = tree.lint();
    run.fails_with(errors);
    assert!(run.stderr.contains(reason), "{}", run.stderr);
  };
  // The old path stays, with its row and without.
  tree.write(MOVED, LEGACY);
  let still = format!("is no pure move: `{OLD}` is still there\n");
  fails(&format!("{MOVED}  # moved from {OLD}\n{OLD}\n{OLDER}\n"), &[&growth(1)], &still);
  let unlisted = format!("{OLD}:1: error[qnt-spec-lint/spec-version");
  fails(&moved_rows(OLD), &[&growth(1), &unlisted], &still);
  // The old path has no row in the base.
  tree.remove(OLD);
  let absent = "crates/actor/kernel/specs/absent.qnt";
  fails(&moved_rows(absent), &[&growth(1)], &format!("the base has no row for `{absent}`; its text is not"));
  // Two rows for one that goes.
  let twin = "crates/actor/kernel/specs/impl/twin_impl.qnt";
  tree.write(twin, LEGACY);
  let twins = format!("{MOVED}  # moved from {OLD}\n{twin}  # moved from {OLD}\n{OLDER}\n");
  fails(&twins, &[&growth(1), &growth(2)], &format!("another row names `{OLD}` too"));
  // A note that names no move.
  tree.remove(twin);
  let note = format!("{MOVED}  # it moved\n{OLDER}\n");
  let row = format!("{LOCK}:1: error[qnt-spec-lint/ratchet-row");
  fails(&note, &[&row, &growth(1)], "names no move");
}

#[test]
fn a_run_that_cannot_read_the_base_still_warns() {
  let tree = Repository::new();
  tree.git(&["checkout", "-q", "--orphan", "other"]);
  tree.git(&["commit", "-q", "-m", "other"]);
  tree.git(&["branch", "-q", "-D", "main"]);
  let run = tree.run(&["qnt-spec-lint", "."], true);
  assert_eq!(run.code, Some(1));
  assert_eq!(run.starting("warning[qnt-spec-lint/legacy-version]: "), 2);
  assert_eq!(run.starting("::warning file="), 2);
}

#[test]
fn a_row_stands_once_for_a_spec_that_is_there() {
  let tree = Repository::new();
  tree.write(LOCK, &format!("{OLDER}\n{OLD}\n{OLD}\n"));
  tree.lint().fails_with(&[
    &format!("{LOCK}:2: error[qnt-spec-lint/ratchet-row"),
    &format!("{LOCK}:3: error[qnt-spec-lint/ratchet-row"),
  ]);
  tree.write(LOCK, &format!("{OLD}\n{OLDER}\n"));
  tree.remove(OLD);
  tree.lint().fails_with(&[&format!("{LOCK}:1: error[qnt-spec-lint/ratchet-row")]);
  tree.write(LOCK, &format!("{OLDER}\n"));
  tree.lint().passes();
  tree.write(OLD, LEGACY);
  tree.lint().fails_with(&[&format!("{OLD}:1: error[qnt-spec-lint/spec-version")]);
}

#[test]
fn an_upgraded_spec_loses_its_row() {
  let tree = Repository::new();
  tree.write(RULES, template(RULES));
  tree.write(LOCK, &format!("{RULES}\n{OLD}\n{OLDER}\n"));
  tree.git(&["add", "-A"]);
  tree.git(&["commit", "-q", "-m", "row"]);
  tree.lint().fails_with(&[&format!("{RULES}:3: error[qnt-spec-lint/ratchet-row")]);
  tree.write(LOCK, &format!("{OLD}\n{OLDER}\n"));
  tree.lint().passes();
}

#[test]
fn the_ratchet_stays_until_its_rules_go() {
  let tree = Repository::new();
  tree.remove(OLD);
  tree.remove(OLDER);
  tree.write(LOCK, "# No row.\n");
  let run = tree.run(&["qnt-spec-lint", "."], true);
  run.passes();
  assert_eq!(run.starting(&format!("warning[qnt-spec-lint/empty-ratchet]: {LOCK}: delete lockfile at 0")), 1);
  assert_eq!(run.starting(&format!("::warning file={LOCK},line=1,title=qnt-spec-lint/empty-ratchet::")), 1);
  tree.remove(LOCK);
  tree.lint().fails_with(&[&format!("{LOCK}:1: error[qnt-spec-lint/ratchet-gone")]);
}

#[test]
fn ci_needs_a_base_to_compare_the_ratchet_with() {
  let tree = Repository::new();
  tree.git(&["checkout", "-q", "--orphan", "other"]);
  tree.git(&["commit", "-q", "-m", "other"]);
  tree.git(&["branch", "-q", "-D", "main"]);
  tree.lint().passes();
  let run = tree.run(&["qnt-spec-lint", "."], true);
  assert_eq!(run.code, Some(1));
  assert_eq!(run.starting(&format!("base commit: none found to compare {LOCK} with")), 1, "{}", run.stderr);
}

#[test]
fn one_file_is_checked_alone() {
  let tree = Repository::new();
  tree.write(RULES, template(RULES));
  tree.write("crates/actor/kernel/specs/new.qnt", LEGACY);
  let lint = |path: &str| tree.run(&["qnt-spec-lint", "--path", path], false);
  for path in [RULES, &format!("./{RULES}"), tree.0.join(RULES).to_str().unwrap()] {
    let run = lint(path);
    run.passes();
    assert_eq!((run.stdout.as_str(), run.stderr.as_str()), ("qnt-spec-lint: ok (1 specs, 0 of them legacy)\n", ""));
  }
  let run = lint(OLD);
  run.passes();
  assert_eq!(run.starting(&format!("warning[qnt-spec-lint/legacy-version]: {OLD}: ")), 1);
  lint("crates/actor/kernel/specs/new.qnt")
    .fails_with(&["crates/actor/kernel/specs/new.qnt:1: error[qnt-spec-lint/spec-version"]);
  for (path, reason) in
    [("Cargo.toml", "Cargo.toml: is no `.qnt` file"), ("no.qnt", "no.qnt: "), ("/", "/: lies outside")]
  {
    let run = lint(path);
    assert!(run.code == Some(1) && run.stderr.starts_with(reason), "{path}: {}", run.stderr);
  }
  for args in [&["qnt-spec-lint", "--path"][..], &["qnt-spec-lint", "--all"], &["qnt-spec-lint", ".", "--path", OLD]] {
    let run = tree.run(args, false);
    assert!(run.code == Some(1) && run.stderr.starts_with("usage: xtask qnt-spec-lint"), "{}", run.stderr);
  }
}

#[test]
fn the_baseline_file_gives_the_commit() {
  let tree = Repository::new();
  tree.write(RULES, template(RULES));
  tree.write("tools/pekko-source/pekko-baseline.env", &format!("PEKKO_BASELINE_COMMIT={}\n", "a".repeat(40)));
  let run = tree.run(&["qnt-spec-lint", "--path", RULES], false);
  assert_eq!(run.code, Some(1));
  assert!(run.errors().contains(&&*format!("{RULES}:7: error[qnt-spec-lint/header-provenance")), "{}", run.stderr);
  tree.write("tools/pekko-source/pekko-baseline.env", "PEKKO_BASELINE_COMMIT=v2.0.0\n");
  let run = tree.lint();
  assert_eq!(run.code, Some(1));
  assert!(run.stderr.starts_with("tools/pekko-source/pekko-baseline.env: no 40-digit"), "{}", run.stderr);
}

#[test]
fn no_lockfile_excuses_a_spec_in_a_foreign_crate() {
  let tree = Repository::new();
  let foreign = "crates/actor/bundle/specs/boundary/task_slot_boundary.qnt";
  tree.write(foreign, template(RULES));
  tree.write("docs/verification/spec-layout.lock", &format!("{foreign}\n"));
  tree.lint().fails_with(&[&format!("{foreign}:1: error[qnt-spec-lint/owning-crate")]);
}

/// The templates pass both commands together, and `spec-kind` still sees a tie that is broken.
#[test]
fn the_templates_pass_both_commands() {
  let tree = Repository::new();
  tree.remove(OLD);
  tree.remove(OLDER);
  tree.write(LOCK, "");
  for path in [API, RULES, MODEL] {
    tree.write(path, template(path));
  }
  let register = |spec: &str, main: &str| {
    let entry = format!(r#"{{"spec": "{spec}", "main": "{main}", "invariant": "invariant"}}"#);
    tree.write(&format!("quint-verify/{main}.json"), &entry);
  };
  register(MODEL, "task_slot_impl");
  register(API, "cancellable_once_contract");
  tree.lint().passes();
  let spec_kind = || tree.run(&["spec-kind", ".", "--check-layout"], false);
  let run = spec_kind();
  assert_eq!((run.code, run.starting("[")), (Some(0), 0), "{}", run.stderr);
  for (from, to, detail) in [
    ("contract::contractHolds(state.seen),", "true,", "does not join `contract::contractHolds(state.seen)`"),
    (
      "contract::contractHolds(state.seen),",
      "contract::contractHolds(state.slot),",
      "does not join `contract::contractHolds(state.seen)`",
    ),
    ("seen: contract::Contract }", "seen: int }", "no `var state: State` with one field of `contract::Contract`"),
  ] {
    assert!(template(MODEL).contains(from));
    tree.write(MODEL, &template(MODEL).replacen(from, to, 1));
    let run = spec_kind();
    let start = format!("[NO_CONTRACT_ABOVE] {MODEL}: ");
    assert!(run.code == Some(1) && run.stderr.contains(&start) && run.stderr.contains(detail), "{}", run.stderr);
  }
  tree.remove(MODEL);
  tree.remove("quint-verify/task_slot_impl.json");
  // Rules under the name of the rules lie well for `spec-kind`, which only misses the model.
  tree.remove(RULES);
  tree.write("crates/actor/kernel/specs/boundary/task_slot_rules.qnt", template(RULES));
  let run = spec_kind();
  assert!(run.stderr.contains("[NO_CONTRACT_FORM]") && !run.stderr.contains("[SPEC_LAYOUT"), "{}", run.stderr);
}

const CAUTION_LOCK: &str = "docs/verification/spec-caution.lock";
const NOTED: &str = "crates/actor/kernel/specs/noted.qnt";
const LASTING: &str = "docs/pekko-differences/7-lasting.yaml";

fn entry(issue: &str, status: &str, more: &str) -> String {
  format!("category: Environment (approved by the owner on 2026-12-24)\nissue: '{issue}'\nstatus: {status}\n{more}")
}

/// The base has a lasting difference, #7 of 2026-12-24, and an older `interface` spec with this
/// comment.
fn with_note(comment: &str) -> Repository {
  let tree = Repository::new();
  tree.write(LASTING, &entry("#7", "—", ""));
  tree.write(LOCK, &format!("{NOTED}\n{OLD}\n{OLDER}\n"));
  tree.write(NOTED, &format!("// spec-kind: interface\n{comment}\nmodule noted {{}}\n"));
  tree.git(&["add", "-A"]);
  tree.git(&["commit", "-q", "-m", "noted"]);
  tree
}

#[test]
fn a_note_and_its_lasting_difference_stand_together() {
  for comment in [
    "// CAUTION (2026-12-24, #7): it differs.",
    "// CAUTION (2026-12-24,\n// #7): it differs, see docs/pekko-differences/7-lasting.yaml.",
    "// CAUTION (2026-12-24, #7): it differs.\n//\n// Recorded in docs/pekko-differences/7-lasting.yaml.",
    "// Nothing differs.",
  ] {
    let run = with_note(comment).lint();
    run.passes();
    assert_eq!(run.starting("warning[qnt-spec-lint/caution-link]"), 0, "{comment}");
  }
}

#[test]
fn a_note_without_a_lasting_difference_is_an_orphan() {
  let tree = with_note("// CAUTION (2026-12-24, #8): it differs.");
  let orphan = format!("{NOTED}:2: error[qnt-spec-lint/caution-orphan");
  let run = tree.lint();
  run.fails_with(&[&orphan]);
  assert!(run.stderr.contains("no entry of docs/pekko-differences/ has #8\n"), "{}", run.stderr);
  // A temporary difference is not approved to stay, and one spec alone is checked in the same way.
  tree.write("docs/pekko-differences/8.yaml", &entry("#8", "open", ""));
  for args in [&["qnt-spec-lint"][..], &["qnt-spec-lint", "--path", NOTED][..]] {
    let run = tree.run(args, false);
    run.fails_with(&[&orphan]);
    assert!(run.stderr.contains("has #8 as temporary only\n"), "{}", run.stderr);
  }
}

#[test]
fn a_linked_difference_needs_its_own_note() {
  let missing = format!("{NOTED}:1: error[qnt-spec-lint/caution-link");
  let named = "// Differs, see docs/pekko-differences/7-lasting.yaml.";
  let run = with_note(named).lint();
  run.fails_with(&[&missing]);
  assert!(
    run.stderr.contains("cites an approval that docs/pekko-differences/7-lasting.yaml records"),
    "{}",
    run.stderr
  );

  // The link may also stand in the entry, unless nobody can see the difference.
  let tree = with_note("// Nothing is said.");
  tree.write(LASTING, &entry("#7", "—", "topic: the model is noted.qnt\n"));
  tree.lint().fails_with(&[&missing]);
  tree.write(LASTING, &entry("#7", "—", "topic: the model is noted.qnt\napi_visible: false\n"));
  tree.lint().passes();
  tree.write(LASTING, &entry("#7", "—", "topic: the model is un-noted.qnt\n"));
  tree.lint().passes();

  // A day that the entry does not have is no approval, and a note counts for the entry that it
  // names.
  let at_the_note = format!("{NOTED}:2: error[qnt-spec-lint/caution-link");
  let tree = with_note("// CAUTION (2026-12-23, #7): it differs.");
  tree.lint().fails_with(&[&at_the_note]);
  // An entry that nobody can see needs no note, whatever the day is.
  tree.write(LASTING, &entry("#7", "—", "api_visible: false\n"));
  tree.lint().passes();
  let tree = with_note(&format!("// CAUTION (2026-12-24, #7): see 7-other.yaml.\n//\n{named}"));
  tree.write("docs/pekko-differences/7-other.yaml", &entry("#7", "—", ""));
  tree.lint().fails_with(&[&at_the_note]);
}

#[test]
fn the_list_of_missing_notes_only_shrinks() {
  let row = "7-lasting.yaml noted.qnt";
  let tree = with_note("// Differs, see docs/pekko-differences/7-lasting.yaml.");
  // The change that brings the list may fill it, and every row warns on every run.
  tree.write(CAUTION_LOCK, &format!("# A comment.\n{row}\n"));
  let run = tree.run(&["qnt-spec-lint"], true);
  run.passes();
  assert_eq!(run.starting(&format!("warning[qnt-spec-lint/caution-link]: {NOTED}: no `CAUTION` cites")), 1);
  assert_eq!(run.starting(&format!("::warning file={NOTED},line=1,title=qnt-spec-lint/caution-link::{NOTED}: ")), 1);

  // Once the base has the list, no row comes in.
  tree.write(CAUTION_LOCK, "# No row.\n");
  tree.git(&["add", "-A"]);
  tree.git(&["commit", "-q", "-m", "list"]);
  tree.write(CAUTION_LOCK, &format!("{row}\n"));
  tree.lint().fails_with(&[&format!("{CAUTION_LOCK}:1: error[qnt-spec-lint/ratchet-growth")]);

  // A row goes with its pair, with the note, and never twice.
  tree.git(&["add", "-A"]);
  tree.git(&["commit", "-q", "-m", "row"]);
  tree.lint().passes();
  tree.write(CAUTION_LOCK, &format!("{row}\n{row}\n8.yaml noted.qnt\n"));
  let at = |line: usize, rule: &str| format!("{CAUTION_LOCK}:{line}: error[qnt-spec-lint/{rule}");
  tree.lint().fails_with(&[&at(2, "ratchet-row"), &at(3, "caution-row")]);
  tree.write(CAUTION_LOCK, &format!("{row}\n"));
  tree.write(NOTED, "// spec-kind: interface\n// CAUTION (2026-12-24, #7): it differs, see 7-lasting.yaml.\n");
  tree.lint().fails_with(&[&format!("{NOTED}:2: error[qnt-spec-lint/caution-row")]);

  // An empty list asks to be deleted, and may not just go.
  tree.write(CAUTION_LOCK, "# No row.\n");
  let run = tree.lint();
  run.passes();
  assert_eq!(run.starting(&format!("warning[qnt-spec-lint/empty-ratchet]: {CAUTION_LOCK}: ")), 1);
  tree.remove(CAUTION_LOCK);
  tree.lint().fails_with(&[&at(1, "ratchet-gone")]);
}
