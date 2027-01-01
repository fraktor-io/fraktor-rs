// SPDX-License-Identifier: Apache-2.0
//! `xtask replay-pool` with a `cargo` that builds nothing and test binaries that are shell scripts.
use std::{
  collections::BTreeSet,
  env, fs,
  os::unix::fs::{symlink, PermissionsExt},
  path::{Path, PathBuf},
  process::{Command, Output},
};

use serde_json::Value;
use tempfile::TempDir;

use super::ROOT;

/// Names the package of `-p`, or `kernel` for `--manifest-path`, and prints its test binary, which
/// has a name of its own for each suite.
const CARGO: &str = r#"#!/bin/sh
unit=kernel
while [ $# -gt 0 ]; do
  [ "$1" = -p ] && unit=$2
  shift
done
echo "$unit" >> "$STUB/built"
[ "$unit" = "$BROKEN_BUILD" ] && { echo 'error: it does not compile' >&2; exit 101; }
mkdir -p "$STUB/repo/$unit"
printf '[package]\nname = "%s"\n' "$unit" > "$STUB/repo/$unit/Cargo.toml"
binary="$STUB/bin/libtest-$(grep -c '' "$STUB/built")"
ln -s libtest "$binary"
echo '{"reason":"build-script-executed"}'
printf '{"reason":"compiler-artifact","profile":{"test":true},"executable":"%s","manifest_path":"%s","target":{"name":"%s","kind":["test"]}}\n' \
  "$binary" "$STUB/repo/$unit/Cargo.toml" "$unit"
"#;

/// `a_plain_test` is not ignored. The last test of a suite and each kernel test end only after a
/// test of another suite has started, which needs two processes at once. Another package would not
/// do: the first two suites of a shard can share one, and their last tests would block both
/// processes.
const LIBTEST: &str = r#"#!/bin/sh
unit=$(basename "$PWD")
suite=$(basename "$0")
case "$*" in
  *--list*)
    case "$*" in *--ignored*) ;; *) echo 'a_plain_test: test' ;; esac
    for n in 0 1 2 3 4 5 6 7; do echo "${unit}_mbt_test::t$n: test"; done
    exit 0 ;;
esac
echo "$3 $FRAKTOR_MBT_TEST_NAME $CARGO_MANIFEST_DIR $PWD $1 $2" >> "$STUB/ran"
touch "$STUB/started-$suite"
case "$3" in kernel_*|*::t7)
  tries=0
  until ls "$STUB" | grep '^started-' | grep -qvx "started-$suite"; do
    tries=$((tries + 1))
    [ $tries -gt 200 ] && { echo 'no other suite started' >&2; exit 9; }
    sleep 0.1
  done ;;
esac
[ "$3" = "$BROKEN_TEST" ] && { echo 'the mutant was not rejected' >&2; exit 101; }
exit 0
"#;

struct Stub(TempDir);

impl Stub {
  fn new() -> Self {
    let stub = Self(tempfile::tempdir().unwrap());
    fs::create_dir_all(stub.path().join("bin")).unwrap();
    fs::create_dir_all(stub.path().join("repo")).unwrap();
    // The registrations give the weights of the shards.
    symlink(Path::new(ROOT).join("mbt-replays"), stub.path().join("repo/mbt-replays")).unwrap();
    for (name, text) in [("cargo", CARGO), ("libtest", LIBTEST)] {
      stub.install(name, text);
    }
    stub
  }

  fn path(&self) -> &Path {
    self.0.path()
  }

  fn install(&self, name: &str, text: &str) {
    let path = self.path().join("bin").join(name);
    fs::write(&path, text).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
  }

  fn run(&self, shard: &str, args: &[&str], envs: &[(&str, &str)]) -> Output {
    let path = format!("{}:{}", self.path().join("bin").display(), env::var("PATH").unwrap());
    Command::new(env!("CARGO_BIN_EXE_xtask"))
      .arg("replay-pool")
      .args(args)
      .current_dir(self.path().join("repo"))
      .env("PATH", path)
      .env("STUB", self.path())
      .env("RUNNER_TEMP", self.path())
      .env("QUINT_SHARD", shard)
      .env("QUINT_SHARDS", "6")
      .envs(envs.iter().copied())
      .output()
      .unwrap()
  }

  fn lines(&self, file: &str) -> Vec<String> {
    let text = fs::read_to_string(self.path().join(file)).unwrap_or_default();
    text.lines().map(str::to_owned).collect()
  }

  fn files(&self) -> Vec<PathBuf> {
    let mut files: Vec<_> =
      fs::read_dir(self.path().join("mbt-test-lists")).unwrap().map(|entry| entry.unwrap().path()).collect();
    files.sort();
    files
  }

  fn records(&self) -> Vec<Value> {
    self.files().iter().map(|file| serde_json::from_str(&fs::read_to_string(file).unwrap()).unwrap()).collect()
  }
}

fn text(bytes: &[u8]) -> String {
  String::from_utf8_lossy(bytes).into_owned()
}

#[test]
fn the_suites_of_a_shard_share_one_pool_and_run_each_test_once() {
  let stub = Stub::new();
  let output = stub.run("5", &[], &[]);
  assert!(output.status.success(), "{}{}", text(&output.stdout), text(&output.stderr));
  let ran = stub.lines("ran");
  let names: BTreeSet<_> = ran.iter().map(|line| line.split(' ').next().unwrap()).collect();
  assert_eq!(names.len(), ran.len(), "{ran:?}");
  for line in &ran {
    let [name, identity, manifest, directory, ignored, exact] = line.split(' ').collect::<Vec<_>>()[..] else {
      panic!("{line}")
    };
    assert_eq!((name, ignored, exact), (identity, "--ignored", "--exact"));
    assert_eq!(fs::canonicalize(manifest).unwrap(), fs::canonicalize(directory).unwrap());
  }
  let selected: BTreeSet<String> = stub
    .records()
    .iter()
    .flat_map(|record| record["binaries"][0]["selected"].as_array().unwrap().clone())
    .map(|name| name.as_str().unwrap().to_owned())
    .collect();
  assert_eq!(names, selected.iter().map(String::as_str).collect());
  assert!(names.contains("kernel_mbt_test::t4") && !names.contains("kernel_mbt_test::t3"), "{names:?}");
  assert!(text(&output.stdout).contains(&format!("{} passed; 0 failed", ran.len())));
}

#[test]
fn the_record_has_what_the_selection_check_reads() {
  let stub = Stub::new();
  assert!(stub.run("2", &[], &[]).status.success());
  let (kernel, others): (Vec<_>, Vec<_>) =
    stub.records().into_iter().partition(|record| record["binaries"][0]["target"] == "kernel");
  let [kernel] = &kernel[..] else { panic!("{kernel:?}") };
  assert_eq!((&kernel["job"], &kernel["error"]), (&Value::from("quint"), &Value::Null));
  assert_eq!(kernel["shard"], serde_json::json!([2, 6]));
  assert_eq!(kernel["unit_owners"]["fraktor-persistence-kernel"], 5);
  let binary = &kernel["binaries"][0];
  assert_eq!(binary["selected"], serde_json::json!(["kernel_mbt_test::t1", "kernel_mbt_test::t7"]));
  assert_eq!(binary["shard_pool"].as_array().unwrap().len(), 8);
  assert_eq!(binary["compiled"].as_array().unwrap().len(), 9);
  assert_eq!((&binary["manifest"], &binary["mode"]), (&"kernel/Cargo.toml".into(), &"ignored".into()));
  assert!(
    !others.is_empty()
      && others.iter().all(|record| record.get("shard").is_none() && record["binaries"][0]["listed"] == true)
  );
}

#[test]
fn a_failed_test_fails_the_shard_after_the_others_ran() {
  let passing = Stub::new();
  assert!(passing.run("6", &[], &[]).status.success());
  let stub = Stub::new();
  let output = stub.run("6", &[], &[("BROKEN_TEST", "kernel_mbt_test::t5")]);
  assert_eq!(output.status.code(), Some(101));
  let stdout = text(&output.stdout);
  assert!(stdout.contains("test kernel_mbt_test::t5 ... FAILED (exit status: 101"), "{stdout}");
  assert!(stdout.contains(") in kernel kernel\nrerun: cargo test --locked --manifest-path "), "{stdout}");
  assert!(stdout.contains(" -- --ignored --exact kernel_mbt_test::t5\n"), "{stdout}");
  assert!(stdout.contains("the mutant was not rejected") && stdout.contains("; 1 failed"), "{stdout}");
  assert_eq!(stub.lines("ran").len(), passing.lines("ran").len());
}

#[test]
fn a_failed_build_stops_the_shard_before_any_test() {
  let passing = Stub::new();
  assert!(passing.run("5", &[], &[]).status.success());
  let first = passing.lines("built")[0].clone();
  let stub = Stub::new();
  let output = stub.run("5", &[], &[("BROKEN_BUILD", &first)]);
  assert_eq!(output.status.code(), Some(101));
  assert!(text(&output.stderr).contains("error: it does not compile"));
  assert!(text(&output.stdout).ends_with("::endgroup::\n"));
  assert_eq!((stub.lines("built"), stub.lines("ran")), (vec![first], vec![]));
  assert!(stub.records()[0]["error"].as_str().unwrap().contains("does not build"));
}

#[test]
fn the_selection_check_gets_the_owners_and_keeps_its_exit_code() {
  let stub = Stub::new();
  stub.install("python3", "#!/bin/sh\necho \"$*\" > \"$STUB/checked\"\nexit 2\n");
  let output = stub.run("4", &["--check-selection"], &[]);
  assert_eq!(output.status.code(), Some(2));
  let checked = stub.lines("checked").join("");
  assert!(
    checked.starts_with("scripts/mbt_test_selection.py --job quint check --shard 4/6 --unit-owner "),
    "{checked}"
  );
  assert!(checked.contains("--unit-owner fraktor-persistence-kernel=5"), "{checked}");
  let output = stub.run("", &["--shard", "2/4", "--check-selection"], &[]);
  assert_eq!(output.status.code(), Some(2));
  let checked = stub.lines("checked").join("");
  assert!(
    checked.starts_with("scripts/mbt_test_selection.py --job quint check --shard 2/4 --unit-owner "),
    "{checked}"
  );
  for unit in ["fraktor-persistence-kernel", "tools/kernel-source-tests/Cargo.toml"] {
    let owner = checked.split_once(&format!("--unit-owner {unit}=")).unwrap().1.split_whitespace().next().unwrap();
    assert!((1..=4).contains(&owner.parse::<u32>().unwrap()), "{checked}");
  }
}

const CACHED_SHARDS: [&str; 4] = ["1/4", "2/4", "3/4", "4/4"];

/// The shard that runs all tests of `unit`, counted from 0.
fn owner(stubs: &[Stub; 4], unit: &str) -> usize {
  stubs[0].records()[0]["unit_owners"][unit].as_u64().unwrap() as usize - 1
}

/// One stub for each of four shards of the `itf-mbt` job, after its run.
fn cached_shards() -> [Stub; 4] {
  CACHED_SHARDS.map(|shard| {
    let stub = Stub::new();
    let output = stub.run("", &["--shard", shard], &[]);
    assert!(output.status.success(), "{}{}", text(&output.stdout), text(&output.stderr));
    stub
  })
}

#[test]
fn the_cached_shards_split_the_suites_and_leave_none_out() {
  let stubs = cached_shards();
  let name = |file: &PathBuf| file.file_name().unwrap().to_str().unwrap().to_owned();
  let mut all: Vec<_> = stubs.iter().flat_map(|stub| stub.files().iter().map(name).collect::<Vec<_>>()).collect();
  all.sort_unstable();
  assert_eq!(all, (0..all.len()).map(|index| format!("quint-mbt-{index:02}.json")).collect::<Vec<_>>());
  let units = stubs.each_ref().map(|stub| stub.lines("built").into_iter().collect::<BTreeSet<_>>());
  let built: BTreeSet<_> = units.iter().flatten().collect();
  assert_eq!(units.iter().map(BTreeSet::len).sum::<usize>(), built.len(), "two shards build one crate");
  for (unit, owned) in [
    ("fraktor-remote", "fraktor-remote-kernel"),
    ("fraktor-stream", "fraktor-stream"),
    ("fraktor-actor", "fraktor-actor"),
    ("fraktor-persistence-kernel", "fraktor-persistence-kernel"),
    ("kernel", "tools/kernel-source-tests/Cargo.toml"),
  ] {
    let shard = owner(&stubs, owned);
    assert!(units[shard].contains(unit), "{unit} is not built on shard {}", shard + 1);
  }

  // The suite of the actor kernel is the last one, and one shard runs it whole.
  let kernel = stubs[owner(&stubs, "tools/kernel-source-tests/Cargo.toml")].records().pop().unwrap();
  assert_eq!(kernel["binaries"][0]["target"], "kernel");
  assert_eq!(kernel["binaries"][0]["selected"].as_array().unwrap().len(), 8);
  assert!(kernel["binaries"][0].get("shard_pool").is_none());
  for (number, stub) in (1..).zip(&stubs) {
    for record in stub.records() {
      assert_eq!(record["shard"], serde_json::json!([number, 4]));
      assert_eq!(record["unit_owners"], stubs[0].records()[0]["unit_owners"], "the shards have different plans");
    }
  }
}

/// `mbt-trace-evidence` for the replays of this repository, with the lists that a shard recorded.
fn evidence_check(stub: &Stub, shard: &[&str], evidence: &[Value]) -> Output {
  let file = stub.path().join("evidence.jsonl");
  fs::write(&file, evidence.iter().map(|line| format!("{line}\n")).collect::<String>()).unwrap();
  Command::new(env!("CARGO_BIN_EXE_xtask"))
    .args(["mbt-trace-evidence", "--job", "quint", "--root", ROOT, "--evidence"])
    .arg(&file)
    .args(shard)
    .output()
    .unwrap()
}

/// Evidence for every registered replay, and each registration's name.
fn evidence_of_every_replay() -> Vec<(String, Value)> {
  let mut evidence = Vec::new();
  for file in fs::read_dir(Path::new(ROOT).join("mbt-replays")).unwrap().map(|entry| entry.unwrap().path()) {
    if file.extension().is_none_or(|extension| extension != "json") {
      continue;
    }
    let row: Value = serde_json::from_str(&fs::read_to_string(&file).unwrap()).unwrap();
    if row["job"] == "quint" && row["mode"] == "quint-connect" {
      let line = serde_json::json!({
        "spec": row["spec"], "test": row["test"], "steps": 1, "exit_code": 0, "mode": "quint-connect"
      });
      evidence.push((file.file_stem().unwrap().to_str().unwrap().to_owned(), line));
    }
  }
  evidence
}

#[test]
fn every_registered_replay_needs_its_evidence_on_one_cached_shard() {
  let stubs = cached_shards();
  let lists = stubs.each_ref().map(|stub| stub.path().join("mbt-test-lists").to_str().unwrap().to_owned());
  let sharded = |at: usize| ["--shard", CACHED_SHARDS[at], "--lists", &lists[at]];
  let evidence = evidence_of_every_replay();
  let lines: Vec<_> = evidence.iter().map(|(_, line)| line.clone()).collect();
  let checked = |output: Output| -> usize {
    assert!(output.status.success(), "{}", text(&output.stderr));
    let summary = text(&output.stdout);
    let count = summary.split_once("ok (").and_then(|(_, rest)| rest.split_once(" registration(s)")).unwrap().0;
    count.parse().unwrap()
  };
  let all = checked(evidence_check(&stubs[0], &[], &lines));
  assert_eq!(all, evidence.len());
  let counts = [0, 1, 2, 3].map(|at| checked(evidence_check(&stubs[at], &sharded(at), &lines)));
  assert!(counts.iter().all(|count| *count > 0));
  assert_eq!(counts.iter().sum::<usize>(), all);

  // Without the evidence of one replay, only the shard that runs it fails, and it names the replay.
  for name in
    ["remote-inbound-streams", "decoder-materialization", "typed-extension-sentinel", "selection", "child-order"]
  {
    let row = fs::read_to_string(Path::new(ROOT).join(format!("mbt-replays/{name}.json"))).unwrap();
    let row: Value = serde_json::from_str(&row).unwrap();
    let runs_on = owner(&stubs, row["package"].as_str().or(row["manifest"].as_str()).unwrap());
    let rest: Vec<_> = evidence.iter().filter(|(other, _)| other != name).map(|(_, line)| line.clone()).collect();
    assert_eq!(rest.len() + 1, evidence.len(), "{name}");
    for other in (0..4).filter(|other| *other != runs_on) {
      assert_eq!(checked(evidence_check(&stubs[other], &sharded(other), &rest)), counts[other], "{name}");
    }
    let output = evidence_check(&stubs[runs_on], &sharded(runs_on), &rest);
    assert_eq!(output.status.code(), Some(1));
    let missing = format!("mbt-replays/{name}.json: missing runtime trace evidence");
    assert!(text(&output.stderr).starts_with(&missing), "{}", text(&output.stderr));
  }
}

/// `mbt-trace-evidence` as the job runs it. The file with the evidence exists only when a test of
/// the shard wrote it.
fn shard_evidence_check(stub: &Stub, shard: &str) -> Output {
  Command::new(env!("CARGO_BIN_EXE_xtask"))
    .args(["mbt-trace-evidence", "--job", "quint", "--root", ROOT, "--shard", shard, "--evidence"])
    .arg(stub.path().join("mbt-trace-evidence.jsonl"))
    .arg("--lists")
    .arg(stub.path().join("mbt-test-lists"))
    .output()
    .unwrap()
}

/// A stub with the scripts of the repository, after the run of `shard`.
fn cached_shard(shard: &str) -> Stub {
  let stub = Stub::new();
  symlink(Path::new(ROOT).join("scripts"), stub.path().join("repo/scripts")).unwrap();
  let output = stub.run("", &["--shard", shard], &[]);
  assert!(output.status.success(), "{shard}: {}{}", text(&output.stdout), text(&output.stderr));
  stub
}

/// Each of the ten crate groups has one of 16 shards, so the last shards have no suite. Shard 2 has
/// more than one: a stub of the kernel suite, which is alone on shard 1, waits for another suite.
#[test]
fn a_cached_shard_without_a_suite_passes_every_step_of_its_job() {
  let owners = cached_shard("2/16").records()[0]["unit_owners"].clone();
  for number in [11, 16] {
    let shard = format!("{number}/16");
    let stub = cached_shard(&shard);
    assert_eq!((stub.lines("built"), stub.lines("ran")), (vec![], vec![]), "{shard}");
    let [record] = &stub.records()[..] else { panic!("{shard}: {:?}", stub.records()) };
    assert_eq!((&record["job"], &record["error"]), (&Value::from("quint"), &Value::Null));
    assert_eq!((&record["shard"], &record["binaries"]), (&serde_json::json!([number, 16]), &serde_json::json!([])));
    assert_eq!(record["unit_owners"], owners, "{shard}: the shards have different plans");

    let selection = stub.run("", &["--shard", &shard, "--check-selection"], &[]);
    assert!(selection.status.success(), "{shard}: {}{}", text(&selection.stdout), text(&selection.stderr));

    assert!(!stub.path().join("mbt-trace-evidence.jsonl").exists());
    let evidence = shard_evidence_check(&stub, &shard);
    assert!(evidence.status.success(), "{shard}: {}", text(&evidence.stderr));
    let summary = format!("mbt-trace-evidence: ok (0 registration(s), 0 unique spec(s), 0 runtime record(s)); shard {shard} has no suite, and other shards run all ");
    assert!(text(&evidence.stdout).starts_with(&summary), "{}", text(&evidence.stdout));
  }
}

/// Only the plan of the shard itself may say that it has nothing to do.
#[test]
fn a_shard_without_evidence_fails_unless_its_own_plan_gives_every_replay_to_another() {
  let refused = |stub: &Stub, shard: &str, reason: &str| {
    let output = shard_evidence_check(stub, shard);
    assert_eq!(output.status.code(), Some(1), "{shard}: {}", text(&output.stdout));
    assert!(text(&output.stderr).contains(reason), "{shard}: {}", text(&output.stderr));
  };
  refused(&cached_shard("2/16"), "2/16", "read evidence ");
  refused(&cached_shard("8/8"), "9/16", "the lists are those of shard 8/8, not of shard 9/16");

  let stub = cached_shard("11/16");
  let unit = "fraktor-persistence-kernel";
  let [file] = &stub.files()[..] else { panic!("{:?}", stub.files()) };
  let record = stub.records().remove(0);
  let changed = |change: &dyn Fn(&mut Value)| {
    let mut record = record.clone();
    change(&mut record["unit_owners"]);
    fs::write(file, record.to_string()).unwrap();
  };
  for owner in [0, 17] {
    changed(&|owners| owners[unit] = owner.into());
    refused(&stub, "11/16", &format!("the plan gives `{unit}` to shard {owner}, not to another shard from 1 to 16"));
  }
  changed(&|owners| {
    owners.as_object_mut().unwrap().remove(unit).unwrap();
  });
  refused(&stub, "11/16", &format!("the plan gives `{unit}` to no shard"));
  changed(&|owners| owners[unit] = 11.into());
  refused(&stub, "11/16", "read evidence ");

  changed(&|_| ());
  fs::write(stub.path().join("mbt-trace-evidence.jsonl"), "not a record\n").unwrap();
  refused(&stub, "11/16", "malformed JSONL evidence line");
  fs::remove_file(file).unwrap();
  refused(&stub, "11/16", "no selection list files found");
}
