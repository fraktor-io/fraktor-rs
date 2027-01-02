// SPDX-License-Identifier: Apache-2.0
//! Replays `first_party_sync_boundary.qnt` on the real `xtask sync-first-party-crates prepare` and
//! `propose`. Git is real and GitHub is a bare repository beside a list of open pull requests. Only
//! `gh` and `cargo update` have stand-ins, because they need the network.
//!
//! A negative control keeps one fact from the command, so that it acts as one without the rule
//! would.
use std::{
  cell::RefCell,
  fs,
  os::unix::fs::PermissionsExt,
  path::{Path, PathBuf},
  process::Command,
  rc::Rc,
  thread,
};

use quint_connect::{
  runner::{run_test, Config, RunConfig, TestConfig},
  Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize};
use workflows_domain::first_party_sync::{Source, SOURCES};

use super::xtask_binary;

const SPEC: &str = "specs/boundary/first_party_sync_boundary.qnt";
const MAIN: &str = "first_party_sync_boundary";
/// The repository that the model follows. The unit tests of `xtask` spell its name and crates out.
const SOURCE: Source = SOURCES[0];
/// The versions 0, 1, and 2 of the model.
const VERSIONS: [&str; 3] = ["0.4.0", "0.5.0", "0.6.0"];
const MANIFESTS: [&str; 2] = ["Cargo.toml", "benchmarks/codspeed/Cargo.toml"];
const LOCKFILES: [&str; 3] = ["Cargo.lock", "benchmarks/codspeed/Cargo.lock", "fuzz/Cargo.lock"];
/// The number of crates that a lockfile holds.
const LOCKED: usize = 3;
const REVIEW: &str = "review.txt";

/// Lists the pull requests of `$REQUESTS`, one empty file in a directory for each, and one of a
/// fork that always has a branch of the same name. It opens only a Draft that is held for a review,
/// and only with the token.
const GH: &str = r#"#!/bin/sh
set -eu
action="$1 $2"
draft=no
label=
while [ $# -gt 0 ]; do
  case "$1" in
    --head) branch=$2 ;;
    --draft) draft=yes ;;
    --label) label=$2 ;;
  esac
  shift
done
mkdir -p "$REQUESTS/$branch"
case "$action" in
  'pr list')
    printf '[{"isCrossRepository":true}'
    for _ in $(ls "$REQUESTS/$branch"); do
      [ -n "${HIDE_REQUESTS-}" ] || printf ',{"isCrossRepository":false}'
    done
    printf ']\n'
    ;;
  'pr create')
    [ "$draft $label $GH_TOKEN" = 'yes merge-hold not-a-real-token' ] || exit 65
    mktemp "$REQUESTS/$branch/XXXXXX" > /dev/null
    echo https://github.com/fraktor-io/fraktor-rs/pull/1
    ;;
  *) exit 64 ;;
esac
"#;

/// `cargo update --manifest-path <path> -p <name>... --precise <version>`
const CARGO: &str = r#"#!/bin/sh
set -eu
[ "$1 $2" = 'update --manifest-path' ]
lockfile="${3%.toml}.lock"
shift 3
names=
while [ "$1" = -p ]; do
  names="$names $2 "
  shift 2
done
[ "$1 ${GH_TOKEN-}" = '--precise ' ] || exit 65
awk -v names="$names" -v version="$2" '
  $1 == "name" { gsub(/"/, "", $3); found = index(names, " " $3 " "); print "name = \"" $3 "\""; next }
  $1 == "version" && found { print "version = \"" version "\""; next }
  { print }
' "$lockfile" > "$lockfile.new"
mv "$lockfile.new" "$lockfile"
"#;

/// Git that shows every branch as the commit of the command itself.
const GIT_WITHOUT_AUTHORS: &str = r#"#!/bin/sh
PATH="${PATH#*:}"
bot='github-actions[bot] <41898282+github-actions[bot]@users.noreply.github.com>'
case " $* " in
  *' log '*) printf '%s\n' "$bot" "$bot" 'chore(deps): sync fraktor-config crates to 0.5.0' 1a '' Cargo.toml ;;
  *) exec git "$@" ;;
esac
"#;

/// Git that shows the crate of a request for some crates at the version before the release.
const GIT_WITHOUT_SOME_CRATES: &str = r#"#!/bin/sh
PATH="${PATH#*:}"
case " $* " in
  *' show '*)
    git "$@" | awk '
      /^fraktor-config-domain = / { print "fraktor-config-domain = \"0.4.0\""; next }
      held && $1 == "version" { print "version = \"0.4.0\""; held = 0; next }
      { held = ($0 == "name = \"fraktor-config-domain\""); print }
    '
    ;;
  *) exec git "$@" ;;
esac
"#;

/// The fact that the command does not learn.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Hidden {
  OpenPullRequests,
  VersionsOfMain,
  AuthorsOfTheBranch,
  CratesOfTheBranch,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Outcome {
  Waiting,
  Taken,
  UnknownSource,
  BadVersion,
  NoCrate,
  ForeignCrate,
  WouldDropWork,
}

impl Outcome {
  /// The reason that the command gives when it fails.
  fn of_error(error: &str) -> Self {
    let reasons = [
      ("is no first-party repository", Self::UnknownSource),
      ("is no SemVer version", Self::BadVersion),
      ("the request names no crate", Self::NoCrate),
      ("does not own the crate \"fraktor-actor\"", Self::ForeignCrate),
      ("so it stays as it is", Self::WouldDropWork),
    ];
    let named = reasons.iter().find(|(reason, _)| error.contains(reason));
    named.unwrap_or_else(|| panic!("the command fails for another reason: {error}")).1
  }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum CrateSet {
  NoCrates,
  SomeCrates,
  OtherCrates,
  EveryCrate,
}

impl CrateSet {
  fn names(self) -> &'static [&'static str] {
    match self {
      | Self::NoCrates => &[],
      | Self::SomeCrates => &SOURCE.crates[..1],
      | Self::OtherCrates => &SOURCE.crates[1..2],
      | Self::EveryCrate => SOURCE.crates,
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Request {
  known_source:    bool,
  valid_version:   bool,
  names_a_crate:   bool,
  names_a_foreign: bool,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
struct Proposal {
  has:      CrateSet,
  reviewed: bool,
  requests: usize,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
struct World {
  main:   usize,
  first:  Proposal,
  second: Proposal,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
struct Seen {
  after:   World,
  outcome: Outcome,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
struct View {
  seen: Seen,
}

fn branch_of(version: usize) -> String {
  format!("chore/sync-config-rs-{}", VERSIONS[version])
}

fn git(directory: &Path, args: &[&str]) -> String {
  let mut command = Command::new("git");
  command.current_dir(directory).args(["-c", "user.name=somebody", "-c", "user.email=somebody@example.invalid"]);
  let output = isolated(command.args(args)).output().unwrap();
  assert!(output.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&output.stderr));
  String::from_utf8(output.stdout).unwrap()
}

/// Keeps the configuration of this machine away from Git.
fn isolated(command: &mut Command) -> &mut Command {
  command.env("GIT_CONFIG_GLOBAL", "/dev/null").env("GIT_CONFIG_NOSYSTEM", "1")
}

fn write_program(path: &Path, text: &str) {
  fs::write(path, text).unwrap();
  fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
}

/// The crates of a request for some crates get the version `some`, and the others `rest`.
fn write_versions(checkout: &Path, some: usize, rest: usize) {
  let named = CrateSet::SomeCrates.names();
  let version = |name: &str| VERSIONS[if named.contains(&name) { some } else { rest }];
  let manifest: String = SOURCE.crates.iter().map(|name| format!("{name} = \"{}\"\n", version(name))).collect();
  for path in MANIFESTS {
    let table = if path == "Cargo.toml" { "[workspace.dependencies]" } else { "[dependencies]" };
    fs::write(checkout.join(path), format!("{table}\n{manifest}serde = \"1\"\n")).unwrap();
  }
  let package = |name: &&str| format!("[[package]]\n{}\n", locked(name, version(name)));
  let lockfile: String = SOURCE.crates[..LOCKED].iter().map(package).collect();
  for path in LOCKFILES {
    fs::write(checkout.join(path), format!("{lockfile}[[package]]\nname = \"serde\"\nversion = \"1.0.0\"\n")).unwrap();
  }
}

fn locked(name: &str, version: &str) -> String {
  format!("name = \"{name}\"\nversion = \"{version}\"\n")
}

type Log = Rc<RefCell<Vec<(String, View)>>>;

struct Replay {
  root:    tempfile::TempDir,
  hidden:  Option<Hidden>,
  outcome: Outcome,
  /// Makes each commit another one.
  commits: usize,
  log:     Log,
}

impl Replay {
  fn new(hidden: Option<Hidden>, log: &Log) -> Self {
    let root = tempfile::tempdir().unwrap();
    for directory in ["bin", "requests"] {
      fs::create_dir(root.path().join(directory)).unwrap();
    }
    write_program(&root.path().join("bin/gh"), GH);
    write_program(&root.path().join("bin/cargo"), CARGO);
    match hidden {
      | Some(Hidden::AuthorsOfTheBranch) => write_program(&root.path().join("bin/git"), GIT_WITHOUT_AUTHORS),
      | Some(Hidden::CratesOfTheBranch) => write_program(&root.path().join("bin/git"), GIT_WITHOUT_SOME_CRATES),
      | _ => {},
    }
    git(root.path(), &["init", "--quiet", "--bare", "--initial-branch=main", "github"]);
    let replay = Self { root, hidden, outcome: Outcome::Waiting, commits: 0, log: Rc::clone(log) };
    let checkout = replay.root.path().join("start");
    git(replay.root.path(), &["clone", "--quiet", &replay.github(), "start"]);
    for directory in ["benchmarks/codspeed", "fuzz"] {
      fs::create_dir_all(checkout.join(directory)).unwrap();
    }
    write_versions(&checkout, 0, 0);
    git(&checkout, &["add", "--all"]);
    git(&checkout, &["commit", "--quiet", "--message", "start"]);
    git(&checkout, &["push", "--quiet", "origin", "HEAD:refs/heads/main"]);
    replay
  }

  fn github(&self) -> String {
    format!("file://{}", self.root.path().join("github").display())
  }

  fn requests(&self, version: usize) -> PathBuf {
    self.root.path().join("requests").join(branch_of(version))
  }

  /// The checkout of a job: one commit without a credential.
  fn checkout(&self, branch: &str) -> tempfile::TempDir {
    let directory = tempfile::tempdir_in(self.root.path()).unwrap();
    git(directory.path(), &["clone", "--quiet", "--depth=1", "--branch", branch, &self.github(), "."]);
    directory
  }

  /// Somebody commits an edit of `branch`.
  fn commit(&mut self, branch: &str, edit: impl FnOnce(&Path)) {
    let checkout = self.checkout(branch);
    edit(checkout.path());
    self.commits += 1;
    fs::write(checkout.path().join("commits.txt"), self.commits.to_string()).unwrap();
    git(checkout.path(), &["add", "--all"]);
    git(checkout.path(), &["commit", "--quiet", "--message", "edit"]);
    git(checkout.path(), &["push", "--quiet", "origin", &format!("HEAD:refs/heads/{branch}")]);
  }

  fn close(&self, version: usize) {
    fs::remove_dir_all(self.requests(version)).unwrap();
  }

  /// Runs both steps of the workflow, the second one only after a change, and says how they ended.
  fn deliver(&self, repository: &str, version: &str, crates: &[&str]) -> Outcome {
    let checkout = self.checkout("main");
    if self.hidden == Some(Hidden::VersionsOfMain) {
      write_versions(checkout.path(), 0, 0);
      git(checkout.path(), &["commit", "--quiet", "--all", "--allow-empty", "--message", "old"]);
    }
    let outputs = checkout.path().join("../outputs");
    fs::write(&outputs, "").unwrap();
    let path = std::env::var("PATH").unwrap();
    let call = |step: &str, token: Option<&str>| {
      let mut command = Command::new(xtask_binary());
      command.current_dir(checkout.path()).args(["sync-first-party-crates", step]);
      command
        .env("PATH", format!("{}:{path}", self.root.path().join("bin").display()))
        .env("REQUESTS", self.root.path().join("requests"))
        .env("GITHUB_OUTPUT", &outputs)
        .env("SOURCE_REPO", repository)
        .env("VERSION", version)
        .env("CRATES", serde_json::to_string(crates).unwrap())
        .env_remove("GH_TOKEN");
      if let Some(token) = token {
        command.env("GH_TOKEN", token);
      }
      if self.hidden == Some(Hidden::OpenPullRequests) {
        command.env("HIDE_REQUESTS", "1");
      }
      isolated(&mut command).output().unwrap()
    };
    let prepared = call("prepare", None);
    if !prepared.status.success() {
      // The second step must refuse the request by itself, too.
      let proposed = call("propose", Some("not-a-real-token"));
      assert!(!proposed.status.success(), "propose takes what prepare refuses: {proposed:?}");
      assert_eq!(proposed.stderr, prepared.stderr, "both steps name the same reason");
      return Outcome::of_error(&String::from_utf8_lossy(&prepared.stderr));
    }
    if fs::read_to_string(&outputs).unwrap() == "changed=true\n" {
      let proposed = call("propose", Some("not-a-real-token"));
      if !proposed.status.success() {
        return Outcome::of_error(&String::from_utf8_lossy(&proposed.stderr));
      }
    }
    Outcome::Taken
  }

  fn reject(&self, request: Request) -> Outcome {
    let repository = if request.known_source { SOURCE.repository } else { "somebody/config-rs" };
    let version = if request.valid_version { VERSIONS[1] } else { "0.5.0; gh auth token" };
    let crates = match (request.names_a_crate, request.names_a_foreign) {
      | (false, _) => &[][..],
      | (true, true) => &[SOURCE.crates[0], "fraktor-actor"],
      | (true, false) => SOURCE.crates,
    };
    self.deliver(repository, version, crates)
  }

  /// Whether every file of `reference` has the crates at `version`.
  fn carries(&self, reference: &str, crates: CrateSet, version: usize) -> bool {
    let (github, version) = (self.root.path().join("github"), VERSIONS[version]);
    let read = |path: &str| git(&github, &["show", &format!("{reference}:{path}")]);
    let names = crates.names();
    let held: Vec<&&str> = names.iter().filter(|name| SOURCE.crates[..LOCKED].contains(name)).collect();
    let manifest = |text: String| names.iter().all(|name| text.contains(&format!("\n{name} = \"{version}\"\n")));
    let lockfile = |text: String| held.iter().all(|name| text.contains(&locked(name, version)));
    MANIFESTS.iter().all(|path| manifest(read(path))) && LOCKFILES.iter().all(|path| lockfile(read(path)))
  }

  fn proposal(&self, version: usize) -> Proposal {
    let (github, name) = (self.root.path().join("github"), branch_of(version));
    let requests = fs::read_dir(self.requests(version)).map_or(0, Iterator::count);
    if git(&github, &["branch", "--list", &name]).is_empty() {
      return Proposal { requests, ..NOTHING };
    }
    let found = [CrateSet::EveryCrate, CrateSet::SomeCrates, CrateSet::OtherCrates]
      .into_iter()
      .find(|crates| self.carries(&name, *crates, version));
    Proposal {
      has: found.unwrap_or_else(|| panic!("{name} has no crate at its version")),
      reviewed: !git(&github, &["ls-tree", "--name-only", &name, "--", REVIEW]).is_empty(),
      requests,
    }
  }

  fn view(&self) -> View {
    let main = (0..VERSIONS.len()).find(|version| self.carries("main", CrateSet::EveryCrate, *version)).unwrap();
    let after = World { main, first: self.proposal(1), second: self.proposal(2) };
    View { seen: Seen { after, outcome: self.outcome } }
  }

  /// Somebody else than the workflow acts.
  fn act(&mut self, action: &str, version: usize) {
    let name = branch_of(version);
    match action {
      | "Merge" => {
        self.commit("main", |checkout| write_versions(checkout, version, version));
        self.close(version);
      },
      | "Close" => self.close(version),
      | "Delete" => {
        git(&self.root.path().join("github"), &["branch", "--quiet", "-D", &name]);
        if self.requests(version).exists() {
          self.close(version);
        }
      },
      | "Amend" => self.commit(&name, |checkout| fs::write(checkout.join(REVIEW), "fix").unwrap()),
      | "TakeBack" => self.commit(&name, |checkout| {
        write_versions(checkout, version, 0);
        fs::write(checkout.join(REVIEW), "other versions").unwrap();
      }),
      | other => panic!("unknown action `{other}`"),
    }
  }
}

impl State<Replay> for View {
  fn from_driver(driver: &Replay) -> Result<Self> {
    Ok(driver.view())
  }
}

fn argument<T: DeserializeOwned>(step: &Step, name: &str) -> T {
  let value = step.nondet_picks.get(name).unwrap_or_else(|| panic!("`{}` has no {name}", step.action_taken));
  T::deserialize(value.clone()).unwrap()
}

impl Driver for Replay {
  type State = View;

  fn config() -> quint_connect::Config {
    quint_connect::Config { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &Step) -> Result {
    self.outcome = Outcome::Waiting;
    match step.action_taken.as_str() {
      | "Init" => *self = Self::new(self.hidden, &self.log),
      | "Release" => {
        let (version, crates): (usize, CrateSet) = (argument(step, "version"), argument(step, "crates"));
        self.outcome = self.deliver(SOURCE.repository, VERSIONS[version], crates.names());
      },
      | "Reject" => self.outcome = self.reject(argument(step, "request")),
      | "MoveMain" => self.commit("main", |_| ()),
      | other => self.act(other, argument(step, "version")),
    }
    self.log.borrow_mut().push((step.action_taken.clone(), self.view()));
    Ok(())
  }
}

const WALKS: usize = 4;
const WALK_STEPS: usize = 12;

/// Replays one named run, or random walks for `init`.
fn play(name: &str, hidden: Option<Hidden>) -> (Result<()>, Vec<(String, View)>) {
  let log = Log::default();
  let driver = Replay::new(hidden, &log);
  let test_name = format!("{MAIN} {name} without {hidden:?}");
  let (spec, main, seed) = (SPEC.to_owned(), Some(MAIN.to_owned()), "0x78".to_owned());
  let result = if name == "init" {
    let (init, step) = (Some("init".into()), Some("step".into()));
    let (max_samples, max_steps) = (Some(WALKS), Some(WALK_STEPS));
    run_test(driver, Config {
      test_name,
      gen_config: RunConfig { spec, main, init, step, max_samples, max_steps, seed },
    })
  } else {
    run_test(driver, Config {
      test_name,
      gen_config: TestConfig { spec, main, test: name.into(), max_samples: Some(1), seed },
    })
  };
  let log = log.borrow().clone();
  (result, log)
}

/// The step at which the command without the fact departs from the model, its action, and the
/// worlds that the model and the command have there.
fn divergence(run: &str, hidden: Hidden) -> (usize, String, World, World) {
  let (clean, wanted) = play(run, None);
  clean.unwrap_or_else(|error| panic!("{run} must pass when the command learns every fact: {error:#}"));
  let (result, log) = play(run, Some(hidden));
  let error = result.expect_err("a fact that the command does not learn must change what it does");
  assert!(error.to_string().contains("State invariant failed"), "{hidden:?}: {error:#}");
  let step = log.len() - 1;
  (step, log[step].0.clone(), wanted[step].1.seen.after, log[step].1.seen.after)
}

const NOTHING: Proposal = Proposal { has: CrateSet::NoCrates, reviewed: false, requests: 0 };
const SYNCED: Proposal = Proposal { has: CrateSet::EveryCrate, reviewed: false, requests: 1 };

#[test]
fn replays_every_run_and_random_walks() {
  // The run and the number of its states.
  const RUNS: [(&str, usize); 9] = [
    ("repeatedEventTest", 7),
    ("lateEventTest", 4),
    ("reviewedBranchTest", 7),
    ("reviewedBehindTest", 12),
    ("otherCratesTest", 8),
    ("repairTest", 9),
    ("twoReleasesTest", 6),
    ("refusedRequestTest", 7),
    ("init", WALKS * (WALK_STEPS + 1)),
  ];
  thread::scope(|scope| {
    for (name, states) in RUNS {
      scope.spawn(move || {
        let (result, log) = play(name, None);
        result.unwrap_or_else(|error| panic!("{name} at {:?}: {error:#}", log.last()));
        assert_eq!(log.len(), states, "{name}: states");
        if name == "init" {
          for action in ["Release", "Reject", "Merge", "Close", "Delete", "Amend", "TakeBack", "MoveMain"] {
            assert!(log.iter().any(|(taken, _)| taken == action), "the walks never take {action}");
          }
        }
      });
    }
  });
}

#[test]
fn open_a_second_pull_request_diverges() {
  let wanted = World { main: 0, first: SYNCED, second: NOTHING };
  let found = World { first: Proposal { requests: 2, ..SYNCED }, ..wanted };
  let release = "Release".to_owned();
  assert_eq!(divergence("repeatedEventTest", Hidden::OpenPullRequests), (2, release, wanted, found));
}

#[test]
fn propose_an_older_version_diverges() {
  let wanted = World { main: 2, first: NOTHING, second: Proposal { requests: 0, ..SYNCED } };
  let found = World { first: SYNCED, ..wanted };
  let release = "Release".to_owned();
  assert_eq!(divergence("lateEventTest", Hidden::VersionsOfMain), (3, release, wanted, found));
}

#[test]
fn push_that_drops_work_diverges() {
  let release = || "Release".to_owned();
  let some = Proposal { has: CrateSet::SomeCrates, ..SYNCED };
  let wanted = World { main: 0, first: Proposal { reviewed: true, ..some }, second: NOTHING };
  let found = World { first: SYNCED, ..wanted };
  assert_eq!(divergence("reviewedBehindTest", Hidden::AuthorsOfTheBranch), (3, release(), wanted, found));
  let wanted = World { first: some, ..wanted };
  let found = World { first: Proposal { has: CrateSet::OtherCrates, ..SYNCED }, ..wanted };
  assert_eq!(divergence("otherCratesTest", Hidden::CratesOfTheBranch), (2, release(), wanted, found));
}
