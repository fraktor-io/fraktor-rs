// SPDX-License-Identifier: Apache-2.0
//! A git repository on disk that `xtask qnt-spec-lint` checks, and what the command says of it
//! (#3000). Every answer is read from the exit status and the printed lines of the command.

use std::{
  collections::BTreeMap,
  env, fs,
  path::PathBuf,
  process::{id, Command},
  sync::atomic::{AtomicU64, Ordering},
};

use workflow_verify::xtask_cli;

const LOCK: &str = "docs/verification/spec-version-legacy.lock";
const VERSION: &str = "// spec-version:";
/// A spec that passes the rules of `0.2.x`: the one that is replayed.
const SPEC: &str = include_str!("../../specs/boundary/qnt_spec_lint_version_boundary.qnt");
const SPEC_PATH: &str = "tools/xtask/specs/boundary/qnt_spec_lint_version_boundary.qnt";
const OLD: &str = "tools/demo/specs/old.qnt";
const NEW: &str = "tools/demo/specs/new.qnt";
/// A second spec that claims the row of `OLD`.
const TWIN: &str = "tools/demo/specs/twin.qnt";
const LEGACY: &str = "// spec-kind: impl\nmodule old {}\n";
static TREES: AtomicU64 = AtomicU64::new(0);

/// What the command says of the version lines of a spec.
#[derive(Debug, PartialEq, Eq)]
pub struct HeaderAnswer {
  pub fault:   &'static str,
  pub version: String,
  pub gate:    &'static str,
}

/// The facts of a row, by the names of the model.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RowFacts {
  pub on_disk:       bool,
  pub base_has_lock: bool,
  pub in_base:       bool,
  pub claims_move:   bool,
  pub source_listed: bool,
  pub source_gone:   bool,
  pub unchanged:     bool,
  pub only_claim:    bool,
}

/// One run of the command.
struct Report {
  passed:   bool,
  /// `<file>:<line>: error[qnt-spec-lint/<rule>` and the message.
  errors:   Vec<(String, String)>,
  /// The path and the message of each `legacy-version` warning.
  warnings: Vec<(String, String)>,
  shown:    String,
}

impl Report {
  fn error(&self, at: &str) -> Option<&str> {
    self.errors.iter().find(|(place, _)| place == at).map(|(_, message)| message.as_str())
  }
}

/// The repository of one replay, which goes with it.
pub struct Tree {
  root:  PathBuf,
  /// The base commit for each list of rows, or for no lockfile.
  bases: BTreeMap<Option<Vec<&'static str>>, String>,
}

impl Drop for Tree {
  fn drop(&mut self) {
    if let Err(err) = fs::remove_dir_all(&self.root) {
      eprintln!("{}: {err}", self.root.display());
    }
  }
}

impl Tree {
  pub fn new() -> Self {
    let name = format!("qnt-spec-lint-mbt-{}-{}", id(), TREES.fetch_add(1, Ordering::Relaxed));
    let tree = Self { root: env::temp_dir().join(name), bases: BTreeMap::new() };
    fs::create_dir_all(&tree.root).unwrap();
    tree.put("Cargo.toml", Some("[workspace]\nresolver = \"2\"\n"));
    let baseline = "PEKKO_BASELINE_TAG=v2.0.0\nPEKKO_BASELINE_COMMIT=9fbd2283b1cf701c90a1223bf621942c191db61f\n";
    tree.put("tools/pekko-source/pekko-baseline.env", Some(baseline));
    tree.put(OLD, Some(LEGACY));
    tree.git(&["init", "-q", "-b", "main"]);
    tree.git(&["add", "-A"]);
    tree.git(&["commit", "-q", "-m", "base"]);
    tree
  }

  /// Writes a file, or removes it.
  fn put(&self, path: &str, text: Option<&str>) {
    let file = self.root.join(path);
    match text {
      | Some(text) => {
        fs::create_dir_all(file.parent().unwrap()).unwrap();
        fs::write(file, text).unwrap();
      },
      | None if file.exists() => fs::remove_file(file).unwrap(),
      | None => {},
    }
  }

  fn git(&self, args: &[&str]) -> String {
    let output = Command::new("git")
      .current_dir(&self.root)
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
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
  }

  /// A commit that has `OLD` and a lockfile with these rows, or no lockfile.
  fn base(&mut self, rows: Option<Vec<&'static str>>) -> String {
    if let Some(commit) = self.bases.get(&rows) {
      return commit.clone();
    }
    self.put(OLD, Some(LEGACY));
    self.put(LOCK, rows.as_deref().map(lock).as_deref());
    self.git(&["add", "-A"]);
    self.git(&["commit", "-q", "--allow-empty", "-m", "base"]);
    let commit = self.git(&["rev-parse", "HEAD"]);
    self.bases.insert(rows, commit.clone());
    commit
  }

  /// Runs the command on the tree as it is, against `base`.
  fn lint(&self, base: &str) -> Report {
    let mut command = xtask_cli();
    command.args(["qnt-spec-lint"]).arg(&self.root).env("MBT_BASE_SHA", base);
    for name in ["GITHUB_ACTIONS", "GITHUB_EVENT_NAME", "GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE"] {
      command.env_remove(name);
    }
    let output = command.output().unwrap();
    let stdout = String::from_utf8(output.stdout).unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    let mut report =
      Report { passed: false, errors: vec![], warnings: vec![], shown: format!("{stdout}{stderr}") };
    for line in stderr.lines() {
      if let Some((path, message)) =
        line.strip_prefix("warning[qnt-spec-lint/legacy-version]: ").and_then(|rest| rest.split_once(": "))
      {
        report.warnings.push((path.to_owned(), message.to_owned()));
      } else if let Some((at, message)) = line.split_once("]: ").filter(|(at, _)| at.contains(": error[")) {
        report.errors.push((at.to_owned(), message.to_owned()));
      }
    }
    match output.status.code() {
      | Some(0) => {
        assert!(stdout.starts_with("qnt-spec-lint: ok (") && report.errors.is_empty(), "{}", report.shown);
        report.passed = true;
      },
      | Some(1) => {
        // The number says that no other failure hides among the errors.
        let last = format!("qnt-spec-lint: {} errors", report.errors.len());
        assert_eq!(stderr.lines().last(), Some(last.as_str()), "{}", report.shown);
      },
      | code => panic!("exit status {code:?}: {}", report.shown),
    }
    report
  }

  /// Gives the command a spec with these version lines, with or without a row that the base has
  /// too.
  pub fn read_header(&mut self, versions: &[&str], listed: bool) -> HeaderAnswer {
    let rows = if listed { vec![OLD, SPEC_PATH] } else { vec![OLD] };
    let base = self.base(Some(rows.clone()));
    let lines: String = versions.iter().map(|version| format!("{VERSION} {version}\n")).collect();
    let text = SPEC.replacen(&format!("{VERSION} 0.2.0\n"), &lines, 1);
    self.put(SPEC_PATH, Some(&text));
    self.put(OLD, Some(LEGACY));
    self.put(NEW, None);
    self.put(TWIN, None);
    self.put(LOCK, Some(&lock(&rows)));
    let report = self.lint(&base);
    assert!(report.errors.iter().all(|(at, _)| at.starts_with(SPEC_PATH)), "{}", report.shown);
    header_answer(&report, &text)
  }

  /// Gives the command a row for `NEW` with these facts, and reads what it says of that row.
  ///
  /// Without a lockfile in the base, `in_base` and `source_listed` have no form on disk, and
  /// neither has `unchanged` without the spec.
  pub fn judge_row(&mut self, facts: RowFacts) -> &'static str {
    let rows = [(facts.in_base, NEW), (facts.source_listed, OLD)];
    let rows = rows.into_iter().filter(|(listed, _)| *listed).map(|(_, path)| path).collect();
    let base = self.base(facts.base_has_lock.then_some(rows));
    let edited = format!("{LEGACY}// Edited.\n");
    let text = if facts.unchanged { LEGACY } else { &edited };
    self.put(SPEC_PATH, None);
    self.put(OLD, (!facts.source_gone).then_some(LEGACY));
    self.put(NEW, facts.on_disk.then_some(text));
    self.put(TWIN, (!facts.only_claim).then_some(LEGACY));
    let row = if facts.claims_move { format!("{NEW}  # moved from {OLD}") } else { NEW.to_owned() };
    let verdict = self.verdict(&base, &row, facts);
    if verdict != "Kept" || !facts.claims_move {
      return verdict;
    }
    // A row that stands for a move has no line of its own. It stands by its note alone: without the
    // note the base must have it.
    match self.verdict(&base, NEW, facts) {
      | "Kept" => "Kept",
      | "Added" => "Moved",
      | other => panic!("{facts:?}: the row stands with its note, and is {other} without it"),
    }
  }

  /// What the command says of `row`, the first one of the lockfile. `Kept` is no error.
  fn verdict(&self, base: &str, row: &str, facts: RowFacts) -> &'static str {
    let twin = format!("{TWIN}  # moved from {OLD}");
    let rows = if facts.only_claim { vec![row] } else { vec![row, &twin] };
    self.put(LOCK, Some(&lock(&rows)));
    let report = self.lint(base);
    let error = |rule: &str| report.error(&format!("{LOCK}:2: error[qnt-spec-lint/{rule}"));
    match (error("ratchet-growth"), error("ratchet-row")) {
      | (None, None) => "Kept",
      | (Some(message), None) if message == format!("`{NEW}` has a row that the base does not have") => "Added",
      | (Some(message), None) if message.starts_with(&format!("`{NEW}` is no pure move: ")) => "ImpureMove",
      | (None, Some(message)) if message == format!("no spec is at `{NEW}`") => "Missing",
      | _ => panic!("{facts:?}: {}", report.shown),
    }
  }
}

/// A lockfile whose first row is on line 2.
fn lock(rows: &[&str]) -> String {
  rows.iter().fold("# The specs without the rules.\n".to_owned(), |text, row| format!("{text}{row}\n"))
}

/// `<major>.<minor>.<patch>` behind `before` in a message.
fn version_after<'a>(message: &'a str, before: &str) -> Option<&'a str> {
  let rest = message.strip_prefix(before)?;
  let end = rest.find(|character: char| !character.is_ascii_digit() && character != '.').unwrap_or(rest.len());
  (end > 0).then_some(&rest[..end])
}

fn header_answer(report: &Report, text: &str) -> HeaderAnswer {
  let answer =
    |fault, version: Option<&str>, gate| HeaderAnswer { fault, version: version.unwrap_or("0.0.0").to_owned(), gate };
  // The command trims the version before it reads it, and then compares the whole line 3 with what
  // it read. So a blank behind the version is refused here and not by the parser.
  if report.error(&format!("{SPEC_PATH}:3: error[qnt-spec-lint/header-order")) == Some("line 3 is not the version") {
    return answer("UnexpectedByte", None, "Malformed");
  }
  let found = |rule: &str| {
    let at = format!(": error[qnt-spec-lint/{rule}");
    report.errors.iter().find(|(place, _)| place.ends_with(&at)).map(|(_, message)| message.as_str())
  };
  if let Some(message) = found("ratchet-row") {
    let version = version_after(message, "a spec of version ");
    assert!(version.is_some() && message.ends_with(&format!(" still has a row in {LOCK}")), "{}", report.shown);
    return answer("NoFault", version, "StaleRow");
  }
  if let Some(message) = found("spec-version") {
    if let Some(reason) = message.strip_prefix("the version is not `<major>.<minor>.<patch>`: ") {
      return answer(fault_of(reason), None, "Malformed");
    }
    if message == "a second `// spec-version:` line" {
      return answer("NoFault", None, "Duplicate");
    }
    if message.ends_with(" has no rules here") {
      return answer("NoFault", version_after(message, "version "), "Unsupported");
    }
    assert!(message.starts_with("a new spec declares "), "{}", report.shown);
    return answer("NoFault", version_after(message, "a new spec declares "), "UnlistedLegacy");
  }
  assert!(report.passed, "{}", report.shown);
  if let Some((_, message)) = report.warnings.iter().find(|(path, _)| path == SPEC_PATH) {
    return answer("NoFault", version_after(message, "declares "), "Legacy");
  }
  // A `0.2.x` spec passes without a word. It passes only when line 3 is the version that the
  // command read, so that line says which one it was.
  let line = text.lines().nth(2).unwrap_or_default();
  answer("NoFault", version_after(line, &format!("{VERSION} ")), "Strict")
}

fn fault_of(reason: &str) -> &'static str {
  match reason {
    | "a number is missing" => "EmptyComponent",
    | "it has fewer than three numbers" => "MissingComponent",
    | "it has more than three numbers" => "ExtraComponent",
    | "a number begins with 0" => "LeadingZero",
    | "a number does not fit 32 bits" => "Overflow",
    | "it has something else than digits and dots" => "UnexpectedByte",
    | other => panic!("unknown reason `{other}`"),
  }
}
