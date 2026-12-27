// SPDX-License-Identifier: Apache-2.0
//! Live `quint-connect` and hash-verified `FRAKTOR_MBT_MODE=cache` replay of
//! `tools/xtask/specs/boundary/release_notes_boundary.qnt` on the command `xtask release-notes`
//! (#3295).
//!
//! Each trace has a Git repository of its own. A step commits, merges, or tags in it, or runs the
//! command and reads the notes and the tag that it writes. A negative control gives the command a
//! history or an option with which it answers as one that breaks a rule would, and names the step
//! and the fields at which the replay stops.

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  fmt, fs,
  path::Path,
  process::Command,
  rc::Rc,
};

use quint_connect::{
  runner::{run_test, Config, RunConfig, TestConfig},
  Driver, Result, State, Step,
};
use serde::{
  de::{DeserializeOwned, Error, MapAccess, SeqAccess, Visitor},
  Deserialize, Deserializer,
};
use serde_json::{Map, Value};
use tempfile::{tempdir, TempDir};
use workflow_verify::xtask_cli;

#[path = "spec_kind/itf_cache_replay.rs"]
#[expect(dead_code, reason = "the fields are read with serde here, so the `json_*` readers serve other replays")]
mod itf_cache_replay;
use itf_cache_replay::{normalize_itf_bigints, replay_cached_entry, ReplayMode};

const SPEC: &str = "specs/boundary/release_notes_boundary.qnt";
const MAIN: &str = "release_notes_boundary";
const SEED: &str = "0x3295";
/// The runs, with the number of their states.
const RUNS: [(&str, usize); 6] = [
  ("headersTest", 10),
  ("footersTest", 10),
  ("releasesTest", 8),
  ("mergeTest", 4),
  ("sideTagTest", 4),
  ("versionsTest", 12),
];
const SECTIONS: [(&str, &str); 6] = [
  ("## Breaking Changes", "Breaking"),
  ("## Features", "Features"),
  ("## Performance", "Performance"),
  ("## Bug Fixes", "BugFixes"),
  ("## Refactors", "Refactors"),
  ("## Other", "Others"),
];

/// What the command under test does wrong.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fault {
  /// A `!` marks no breaking change.
  IgnoresBang,
  /// `BREAKING-CHANGE:` marks no breaking change.
  IgnoresHyphen,
  /// `BREAKING CHANGE:` counts in every paragraph.
  ReadsEveryParagraph,
  /// The tag on the side branch counts as the nearest one.
  PrefersSideTag,
  /// A milestone starts from a nightly.
  MilestoneFromNightly,
  /// A scheduled run keeps the hour of its start.
  KeepsStartHour,
  /// Version 0.0.0 has a nightly.
  ReleasesZero,
  /// Version 0.0.1 counts as 0.0.0.
  SkipsPatch,
}

/// The name of a constructor.
fn tag<'de, D: Deserializer<'de>>(from: D) -> std::result::Result<String, D::Error> {
  #[derive(Deserialize)]
  struct Constructor {
    tag: String,
  }
  Constructor::deserialize(from).map(|constructor| constructor.tag)
}

/// `Message` of the model.
#[derive(Clone, Debug)]
struct Message {
  word: String,
  form: String,
  bang: bool,
  body: String,
}

impl Message {
  /// The text of the commit. `name` stands in the description, so that a line of the notes tells its commit.
  fn text(&self, name: &str, fault: Option<Fault>) -> String {
    let word = self.word.to_ascii_lowercase();
    let bang = if self.bang && fault != Some(Fault::IgnoresBang) { "!" } else { "" };
    let subject = match self.form.as_str() {
      | "Plain" => format!("{word}{bang}: {name}"),
      | "Scoped" => format!("{word}(core){bang}: {name}"),
      | "Capital" => format!("{}{}{bang}: {name}", word[..1].to_ascii_uppercase(), &word[1..]),
      | "OpenScope" => format!("{word}(core{bang}: {name}"),
      | "NoSpace" => format!("{word}{bang}:{name}"),
      | "NoType" => format!("{bang}: {name}"),
      | other => panic!("unknown form `{other}`"),
    };
    let body = match self.body.as_str() {
      | "Empty" => "",
      | "Spaced" => "\n\nWhy it changes.\n\nBREAKING CHANGE: the old way is gone",
      | "Hyphenated" if fault == Some(Fault::IgnoresHyphen) => "\n\nRefs: #1",
      | "Hyphenated" => "\n\nRefs: #1\nBREAKING-CHANGE: the old way is gone",
      | "QuotedAbove" if fault == Some(Fault::ReadsEveryParagraph) => "\n\nBREAKING CHANGE: is what a footer says.",
      | "QuotedAbove" => "\n\nBREAKING CHANGE: is what a footer says.\n\nRefs: #1",
      | "QuotedInProse" => "\n\nA footer says\nBREAKING CHANGE: something.",
      | "NoBlankLine" => "\nBREAKING CHANGE: a part of the subject",
      | "SmallLetters" => "\n\nbreaking change: only capital letters count",
      | other => panic!("unknown body `{other}`"),
    };
    format!("{subject}{body}")
  }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
struct Line {
  at:      usize,
  #[serde(deserialize_with = "tag")]
  section: String,
}

/// What a run of the command shows. The model state also holds what the run could read.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Answer {
  #[serde(deserialize_with = "tag")]
  outcome: String,
  hour:    usize,
  #[serde(deserialize_with = "set")]
  lines:   BTreeSet<Line>,
}

/// A set: a sequence from quint-connect, and `{"#set": [...]}` in the JSON of a cached trace.
fn set<'de, D: Deserializer<'de>>(from: D) -> std::result::Result<BTreeSet<Line>, D::Error> {
  struct Members;
  impl<'de> Visitor<'de> for Members {
    type Value = BTreeSet<Line>;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
      formatter.write_str("a set")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut members: A) -> std::result::Result<Self::Value, A::Error> {
      let mut found = BTreeSet::new();
      while let Some(member) = members.next_element()? {
        found.insert(member);
      }
      Ok(found)
    }

    fn visit_map<A: MapAccess<'de>>(self, mut fields: A) -> std::result::Result<Self::Value, A::Error> {
      match fields.next_entry::<String, Vec<Line>>()? {
        | Some((name, members)) if name == "#set" => Ok(members.into_iter().collect()),
        | other => Err(A::Error::custom(format!("no set: {other:?}"))),
      }
    }
  }
  from.deserialize_any(Members)
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct View {
  seen: Answer,
}

impl View {
  fn new(outcome: &str) -> Self {
    Self { seen: Answer { outcome: outcome.to_owned(), hour: 0, lines: BTreeSet::new() } }
  }
}

/// `Version` of the model as `[workspace.package]` writes it.
fn version_text(version: &str) -> Option<&'static str> {
  match version {
    | "NoVersion" => None,
    | "Zero" => Some("0.0.0"),
    | "Patch" => Some("0.0.1"),
    | "Minor" => Some("0.1.0"),
    | other => panic!("unknown version `{other}`"),
  }
}

/// A Git repository, with the numbers that the model gives its commits.
struct Repository {
  dir:        TempDir,
  version:    Option<&'static str>,
  commits:    BTreeMap<String, usize>,
  milestones: usize,
  sides:      usize,
  side_tag:   Option<String>,
}

impl Repository {
  fn new() -> Self {
    let dir = tempdir().unwrap();
    git(dir.path(), &["init", "-q", "-b", "main"]);
    let mut repository = Self { dir, version: None, commits: BTreeMap::new(), milestones: 0, sides: 0, side_tag: None };
    repository.set_version(Some("0.1.0"), "feat: start");
    repository
  }

  fn set_version(&mut self, version: Option<&'static str>, message: &str) {
    let line = version.map(|version| format!("version = \"{version}\"\n")).unwrap_or_default();
    fs::write(self.root().join("Cargo.toml"), format!("[workspace.package]\n{line}")).unwrap();
    git(self.root(), &["add", "Cargo.toml"]);
    self.version = version;
    self.commit(message);
  }

  fn root(&self) -> &Path {
    self.dir.path()
  }

  fn commit(&mut self, message: &str) {
    git(self.root(), &["commit", "-q", "--allow-empty", "--cleanup=verbatim", "-m", message]);
    let sha = git(self.root(), &["rev-parse", "HEAD"]);
    self.commits.insert(sha, self.commits.len() + 1);
  }

  fn milestone(&mut self) -> String {
    self.milestones += 1;
    let name = format!("v0.{}.0", self.milestones);
    git(self.root(), &["tag", &name]);
    name
  }

  /// A side branch of two commits with a tag on the first one, and its merge. The merge has the side
  /// branch as its second parent, so `--topo-order` lists that branch first.
  fn merge_side(&mut self, kind: &str) {
    git(self.root(), &["checkout", "-q", "-b", "side"]);
    self.commit("docs: first on the side");
    self.sides += 1;
    let name = match kind {
      | "Milestone" => self.milestone(),
      | "Nightly" => {
        let name = format!("v0.1.0-nightly.20261201-{:02}", self.sides);
        git(self.root(), &["tag", &name]);
        name
      },
      | other => panic!("unknown kind `{other}`"),
    };
    self.side_tag = Some(name);
    self.commit("docs: second on the side");
    git(self.root(), &["checkout", "-q", "main"]);
    git(self.root(), &["merge", "-q", "--no-ff", "-m", "Merge side", "side"]);
    git(self.root(), &["branch", "-q", "-D", "side"]);
  }

  /// Runs the command, and reads the lines of its notes, if it wrote any, and what it printed on
  /// its two streams.
  fn run(&self, args: &[&str]) -> (std::result::Result<(String, String), String>, BTreeSet<Line>) {
    let notes = tempdir().unwrap();
    let file = notes.path().join("notes.md");
    let out = xtask_cli()
      .current_dir(self.root())
      .arg("release-notes")
      .args(args)
      .arg("--notes-file")
      .arg(&file)
      .output()
      .unwrap();
    let text = |bytes: &[u8]| String::from_utf8(bytes.to_vec()).unwrap().trim().to_owned();
    let answer = if out.status.success() { Ok((text(&out.stdout), text(&out.stderr))) } else { Err(text(&out.stderr)) };
    (answer, fs::read_to_string(file).map(|notes| self.lines(&notes)).unwrap_or_default())
  }

  fn lines(&self, notes: &str) -> BTreeSet<Line> {
    let mut section = None;
    let mut lines = BTreeSet::new();
    for line in notes.lines().skip(1).filter(|line| !line.is_empty()) {
      if let Some((_, name)) = SECTIONS.iter().find(|(title, _)| *title == line) {
        section = Some(*name);
        continue;
      }
      let short = line.rsplit_once('(').and_then(|(_, end)| end.strip_suffix(')')).unwrap();
      let found: Vec<_> = self.commits.iter().filter(|(sha, _)| sha.starts_with(short)).collect();
      let [(_, at)] = found.as_slice() else { panic!("{line} names not one commit") };
      let line = Line { at: **at, section: section.unwrap().to_owned() };
      assert!(lines.insert(line.clone()), "{line:?} is listed twice");
    }
    lines
  }
}

fn git(root: &Path, args: &[&str]) -> String {
  let identity = ["-c", "user.name=t", "-c", "user.email=t@example.invalid", "-c", "commit.gpgsign=false"];
  let out = Command::new("git").current_dir(root).args(identity).args(args).output().unwrap();
  assert!(out.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&out.stderr));
  String::from_utf8(out.stdout).unwrap().trim().to_owned()
}

type Log = Rc<RefCell<Vec<(String, View)>>>;

struct Replay {
  fault:      Option<Fault>,
  repository: Repository,
  view:       View,
  log:        Log,
}

/// The arguments of a call, by their names.
type Arguments<'a> = &'a dyn Fn(&str) -> std::result::Result<Value, String>;

fn argument<T: DeserializeOwned>(arguments: Arguments, name: &str) -> std::result::Result<T, String> {
  serde_json::from_value(normalize_itf_bigints(&arguments(name)?)).map_err(|err| format!("{name}: {err}"))
}

fn constructor(arguments: Arguments, name: &str) -> std::result::Result<String, String> {
  tag(arguments(name)?).map_err(|err| format!("{name}: {err}"))
}

impl Replay {
  fn new(fault: Option<Fault>, log: Log) -> Self {
    Self { fault, repository: Repository::new(), view: View::new("NotRun"), log }
  }

  fn call(&mut self, action: &str, arguments: Arguments) -> std::result::Result<View, String> {
    match action {
      | "Init" => {
        self.repository = Repository::new();
        self.view = View::new("NotRun");
      },
      | "Write" => {
        let message = Message {
          word: constructor(arguments, "word")?,
          form: constructor(arguments, "form")?,
          bang: argument(arguments, "bang")?,
          body: constructor(arguments, "body")?,
        };
        let name = format!("change {}", self.repository.commits.len() + 1);
        self.repository.commit(&message.text(&name, self.fault));
      },
      | "MergeSide" => self.repository.merge_side(&constructor(arguments, "kind")?),
      | "SetVersion" => {
        let version = version_text(&constructor(arguments, "version")?);
        let written = match (self.fault, version) {
          | (Some(Fault::ReleasesZero), Some("0.0.0")) => Some("0.1.0"),
          | (Some(Fault::SkipsPatch), Some("0.0.1")) => Some("0.0.0"),
          | _ => version,
        };
        self.repository.set_version(written, "chore: change the version");
      },
      | "ReleaseMilestone" => self.view = self.release_milestone(),
      | "ReleaseNightly" => {
        self.view = self.release_nightly(argument(arguments, "hour")?, argument(arguments, "scheduled")?);
      },
      | other => return Err(format!("unknown action `{other}`")),
    }
    self.log.borrow_mut().push((action.to_owned(), self.view.clone()));
    Ok(self.view.clone())
  }

  fn release_milestone(&mut self) -> View {
    if self.fault == Some(Fault::MilestoneFromNightly) {
      // The command reads the nightly on this commit as a milestone.
      for (n, nightly) in git(self.repository.root(), &["tag", "--list", "*-nightly.*"]).lines().enumerate() {
        git(self.repository.root(), &["tag", "-f", &format!("v9.{n}.0"), nightly]);
      }
    }
    let name = self.repository.milestone();
    let (answer, lines) = self.repository.run(&["milestone", &name]);
    assert_eq!(answer, Ok((String::new(), String::new())), "a milestone prints neither a tag nor a warning");
    View { seen: Answer { lines, ..View::new("Released").seen } }
  }

  fn release_nightly(&mut self, hour: usize, scheduled: bool) -> View {
    let root = self.repository.root();
    if let (Some(Fault::PrefersSideTag), Some(side)) = (self.fault, &self.repository.side_tag) {
      // The command does not see the tag that is nearer.
      for name in git(root, &["tag"]).lines().filter(|name| name != side) {
        git(root, &["tag", "-d", name]);
      }
    }
    let at = format!("20261227{hour:02}");
    let mut args = vec!["nightly", "HEAD", "--at", &at];
    if scheduled && self.fault != Some(Fault::KeepsStartHour) {
      args.push("--scheduled");
    }
    let (answer, lines) = self.repository.run(&args);
    match answer {
      | Ok((name, reason)) if name.is_empty() => {
        let warned = reason.starts_with("::warning::No nightly release: Cargo.toml ");
        assert!(warned || reason.contains("no commit since"), "no tag for another reason: {reason}");
        View { seen: Answer { lines, ..View::new(if warned { "Warned" } else { "Quiet" }).seen } }
      },
      | Ok((name, _)) => {
        let version = self.repository.version.expect("a tag needs a version");
        let hour = name.strip_prefix(&format!("v{version}-nightly.20261227-")).and_then(|hour| hour.parse().ok());
        git(root, &["tag", &name]);
        View { seen: Answer { outcome: "Released".into(), hour: hour.unwrap_or_else(|| panic!("tag {name}")), lines } }
      },
      | Err(error) => {
        let reason = ["is not a UTC time", "already exists on an earlier commit"].iter().any(|r| error.contains(r));
        assert!(reason, "refused for another reason: {error}");
        View { seen: Answer { lines, ..View::new("Refused").seen } }
      },
    }
  }
}

impl State<Replay> for View {
  fn from_driver(driver: &Replay) -> Result<Self> {
    Ok(driver.view.clone())
  }
}

impl Driver for Replay {
  type State = View;

  fn config() -> quint_connect::Config {
    quint_connect::Config { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &Step) -> Result<()> {
    let arguments = |name: &str| {
      let pick = step.nondet_picks.get(name).ok_or_else(|| format!("no argument `{name}`"))?;
      serde_json::to_value(pick).map_err(|err| format!("{name}: {err}"))
    };
    self.call(&step.action_taken, &arguments).unwrap_or_else(|err| panic!("{}: {err}", step.action_taken));
    Ok(())
  }
}

fn call_json(replay: &mut Replay, action: &str, fields: &Map<String, Value>) -> std::result::Result<View, String> {
  replay.call(action, &|name| fields.get(name).cloned().ok_or_else(|| format!("no argument `{name}`")))
}

/// Replays one named run, or random walks for `init`.
fn replay(name: &str, fault: Option<Fault>) -> (std::result::Result<(), String>, Vec<(String, View)>) {
  let log = Log::default();
  let mut driver = Replay::new(fault, Rc::clone(&log));
  let test_name = format!("{MAIN} {name} {fault:?}");
  let (spec, main, seed) = (SPEC.to_owned(), Some(MAIN.to_owned()), SEED.to_owned());
  let result = match (ReplayMode::from_env().unwrap(), name) {
    | (ReplayMode::Cache, _) => {
      let directory = Path::new(env!("CARGO_MANIFEST_DIR"));
      replay_cached_entry(directory, &format!("{MAIN}/{name}"), |action, fields| call_json(&mut driver, action, fields))
    },
    | (ReplayMode::Live, "init") => run_test(driver, Config {
      test_name,
      gen_config: RunConfig {
        spec,
        main,
        init: Some("init".into()),
        step: Some("step".into()),
        max_samples: Some(10),
        max_steps: Some(8),
        seed,
      },
    })
    .map_err(|err| format!("{err:#}")),
    | (ReplayMode::Live, _) => run_test(driver, Config {
      test_name,
      gen_config: TestConfig { spec, main, test: name.into(), max_samples: Some(1), seed },
    })
    .map_err(|err| format!("{err:#}")),
  };
  let log = log.borrow().clone();
  (result, log)
}

/// Where a replay stops: the step, the call, and the answers of the model and of the command.
#[derive(Debug, PartialEq, Eq)]
struct Divergence {
  step:     usize,
  action:   String,
  outcomes: (String, String),
  hours:    (usize, usize),
  /// The lines of the model that the command does not write.
  missing:  Vec<(usize, String)>,
  /// The lines of the command that the model does not have.
  extra:    Vec<(usize, String)>,
}

fn divergence(run: &str, fault: Fault) -> Divergence {
  let (clean, wanted) = replay(run, None);
  clean.unwrap_or_else(|err| panic!("{run} must pass without a fault: {err}"));
  let (result, log) = replay(run, Some(fault));
  let error = result.expect_err("a command with the fault must not match the model");
  assert!(error.to_ascii_lowercase().contains("state invariant failed"), "{fault:?} on {run}: {error}");
  let step = log.len() - 1;
  let (action, got) = log[step].clone();
  let model = &wanted[step].1.seen;
  let only = |of: &BTreeSet<Line>, not_in: &BTreeSet<Line>| {
    of.difference(not_in).map(|line| (line.at, line.section.clone())).collect()
  };
  Divergence {
    step,
    action,
    outcomes: (model.outcome.clone(), got.seen.outcome.clone()),
    hours: (model.hour, got.seen.hour),
    missing: only(&model.lines, &got.seen.lines),
    extra: only(&got.seen.lines, &model.lines),
  }
}

fn outcomes(model: &str, command: &str) -> (String, String) {
  (model.to_owned(), command.to_owned())
}

/// A divergence in the lines of the notes alone.
fn in_lines(step: usize, action: &str, hour: usize, missing: &[(usize, &str)], extra: &[(usize, &str)]) -> Divergence {
  let owned = |lines: &[(usize, &str)]| lines.iter().map(|(at, section)| (*at, (*section).to_owned())).collect();
  Divergence {
    step,
    action: action.into(),
    outcomes: outcomes("Released", "Released"),
    hours: (hour, hour),
    missing: owned(missing),
    extra: owned(extra),
  }
}

#[test]
#[ignore = "quint-connect dual-mode MBT (runs via xtask replay-pool)"]
fn replays_every_run_and_random_walks() {
  let mut outcomes = BTreeSet::new();
  let mut sections = BTreeSet::new();
  for (run, states) in RUNS {
    let (result, log) = replay(run, None);
    result.unwrap_or_else(|err| panic!("{run}: {err}"));
    assert_eq!(log.len(), states, "{run} must replay from its first state to its last");
    for (_, view) in log {
      outcomes.insert(view.seen.outcome);
      sections.extend(view.seen.lines.into_iter().map(|line| line.section));
    }
  }
  assert_eq!(outcomes, ["NotRun", "Quiet", "Refused", "Released", "Warned"].map(str::to_owned).into());
  assert_eq!(sections, SECTIONS.map(|(_, name)| name.to_owned()).into(), "a section is never replayed");
  let (result, log) = replay("init", None);
  result.unwrap_or_else(|err| panic!("random walks: {err}"));
  assert!(log.len() >= 80, "the walks have {} states", log.len());
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn ignores_bang_diverges() {
  let expected =
    in_lines(9, "ReleaseNightly", 9, &[(2, "Breaking"), (6, "Breaking")], &[(2, "Features"), (6, "Others")]);
  assert_eq!(divergence("headersTest", Fault::IgnoresBang), expected);
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn ignores_hyphen_diverges() {
  let expected = in_lines(9, "ReleaseMilestone", 0, &[(3, "Breaking")], &[(3, "BugFixes")]);
  assert_eq!(divergence("footersTest", Fault::IgnoresHyphen), expected);
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn reads_every_paragraph_diverges() {
  let expected =
    in_lines(9, "ReleaseMilestone", 0, &[(4, "BugFixes"), (9, "Others")], &[(4, "Breaking"), (9, "Breaking")]);
  assert_eq!(divergence("footersTest", Fault::ReadsEveryParagraph), expected);
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn prefers_side_tag_diverges() {
  let expected = in_lines(3, "ReleaseNightly", 12, &[(2, "Others")], &[]);
  assert_eq!(divergence("mergeTest", Fault::PrefersSideTag), expected);
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn milestone_from_nightly_diverges() {
  let expected = in_lines(7, "ReleaseMilestone", 0, &[(1, "Features"), (2, "BugFixes")], &[]);
  assert_eq!(divergence("releasesTest", Fault::MilestoneFromNightly), expected);
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn keeps_start_hour_diverges() {
  let expected = Divergence { hours: (0, 11), ..in_lines(1, "ReleaseNightly", 0, &[], &[]) };
  assert_eq!(divergence("releasesTest", Fault::KeepsStartHour), expected);
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn releases_zero_diverges() {
  let expected = Divergence {
    outcomes: outcomes("Warned", "Released"),
    hours: (0, 9),
    ..in_lines(2, "ReleaseNightly", 0, &[], &[(1, "Features"), (2, "Others")])
  };
  assert_eq!(divergence("versionsTest", Fault::ReleasesZero), expected);
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn skips_patch_diverges() {
  let missing = [(1, "Features"), (2, "Others"), (3, "Others"), (4, "Others")];
  let expected = Divergence {
    outcomes: outcomes("Released", "Warned"),
    hours: (9, 0),
    ..in_lines(6, "ReleaseNightly", 0, &missing, &[])
  };
  assert_eq!(divergence("versionsTest", Fault::SkipsPatch), expected);
}
