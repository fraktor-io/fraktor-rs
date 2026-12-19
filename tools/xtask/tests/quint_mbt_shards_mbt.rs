// SPDX-License-Identifier: Apache-2.0
//! Replays `specs/quint_mbt_shards.qnt` states through the real `quint-mbt-shards` binary, each in
//! a fresh directory with its `mbt-replays/`, a `cargo` that prints the package targets and a
//! `python3` that records each command and fails the one the state names. The expected command
//! lines are built here from the state, not read from the binary. The negative controls replay the
//! same states against wrappers that break the binary the way each control names.
use std::{
  collections::{BTreeMap, BTreeSet},
  fs,
  os::unix::fs::PermissionsExt,
  path::Path,
  process::{Command, Output},
};

use quint_mbt_shards_domain::{place, runs_on, Origin, Package, Registration, Target};
use serde_json::{json, Value};

const BIN: &str = env!("CARGO_BIN_EXE_quint-mbt-shards");
const KERNEL_STEP: &str = "quint-connect MBT";
const KERNEL_MANIFEST: &str = "tools/kernel-source-tests/Cargo.toml";
const KERNEL_TARGET: &str = "kernel_source_tests";
const OTHER_STEP: &str = "Typed delivery MBT";

/// Records its arguments, tab-separated, one call per line. The call numbered `@FAIL@` exits 1,
/// or, under `FAKE_SWALLOW`, leaves `failed` behind and exits 0. Under `FAKE_DUP` it records every
/// `--test <target>` twice, and under `FAKE_SPLIT` it records the words of a step as arguments of
/// their own, as a command passed through a shell would arrive. Under `FAKE_DROP_SUITES` it ignores
/// every `run` command but the kernel one.
const FAKE_PYTHON: &str = r#"#!/bin/sh
if [ -n "$FAKE_DROP_SUITES" ]; then
  case " $* " in *" --manifest-path "*) ;; *" run "*) exit 0 ;; esac
fi
prev=
for a in "$@"; do
  if [ -n "$FAKE_SPLIT" ] && [ "$prev" = --step ]; then
    for w in $a; do printf '%s\t' "$w" >> calls.log; done
  else
    printf '%s\t' "$a" >> calls.log
  fi
  if [ -n "$FAKE_DUP" ] && [ "$prev" = --test ]; then printf -- '--test\t%s\t' "$a" >> calls.log; fi
  prev=$a
done
printf '\n' >> calls.log
if [ "$(wc -l < calls.log)" -eq @FAIL@ ]; then
  if [ -n "$FAKE_SWALLOW" ]; then touch failed; exit 0; fi
  exit 1
fi
exit 0
"#;

/// One target that one command names: step, package, library or integration test, target.
type Pick = (String, String, bool, String);

fn package_of(unit: &str) -> &'static str {
  match unit {
    | "testkit" => "fraktor-testkit",
    | "actor" => "fraktor-actor",
    | "other" => "fraktor-testkit-typed",
    | other => panic!("unknown unit {other}"),
  }
}

fn unit_of(package: &str) -> &'static str {
  match package {
    | "fraktor-testkit" => "testkit",
    | "fraktor-actor" => "actor",
    | other => panic!("a command names package {other}"),
  }
}

fn script(path: &Path, text: &str) {
  fs::write(path, text).unwrap();
  fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
}

/// The binary under test: `QUINT_MBT_SHARDS_BIN` when set, so the same replay can be run against an
/// earlier build of the command, and this crate's build otherwise.
fn bin() -> String {
  std::env::var("QUINT_MBT_SHARDS_BIN").ok().filter(|path| !path.is_empty()).unwrap_or_else(|| BIN.to_string())
}

/// The file a registration of the spec is written as. A `malformed` one is the kernel manifest with
/// a target that is not the kernel source tests.
fn row_of(reg: &Value) -> Value {
  let id = reg["id"].as_i64().unwrap();
  let mut row = json!({ "job": "quint", "step": reg["step"], "target": reg["name"], "test": format!("t{id}") });
  match reg["origin"].as_str().unwrap() {
    | "kernel" => {
      row["manifest"] = json!(KERNEL_MANIFEST);
      row["step"] = json!(KERNEL_STEP);
      row["target"] = json!(KERNEL_TARGET);
    },
    | "malformed" => {
      row["manifest"] = json!(KERNEL_MANIFEST);
      row["step"] = json!(KERNEL_STEP);
    },
    | "otherStep" => {
      row["package"] = json!(package_of(reg["unit"].as_str().unwrap()));
      row["step"] = json!(OTHER_STEP);
    },
    | "package" => row["package"] = json!(package_of(reg["unit"].as_str().unwrap())),
    | other => panic!("unknown origin {other}"),
  }
  row
}

/// The registrations, the targets `cargo metadata` reports for them and the two fake tools.
/// `absent.list`, `malformed.list` and `unowned.list` name the files the fail-open wrappers drop.
fn workspace(dir: &Path, regs: &[Value], failing: i64) {
  fs::create_dir_all(dir.join("mbt-replays")).unwrap();
  fs::create_dir_all(dir.join("bin")).unwrap();
  let units = ["testkit", "actor", "other"];
  let mut packages: Vec<Value> = units
    .iter()
    .map(|unit| json!({ "name": package_of(unit), "targets": [{ "name": "tool", "kind": ["bin"] }] }))
    .collect();
  let (mut absent, mut malformed, mut unowned) = (String::new(), String::new(), String::new());
  for reg in regs {
    let file = format!("r{}.json", reg["id"].as_i64().unwrap());
    let kind = reg["kind"].as_str().unwrap();
    match reg["origin"].as_str().unwrap() {
      | "malformed" => malformed.push_str(&format!("{file}\n")),
      | "package" | "otherStep" if kind == "absent" => absent.push_str(&format!("{file}\n")),
      | origin @ ("package" | "otherStep") => {
        if origin == "package" && reg["unit"] == "other" {
          unowned.push_str(&format!("{file}\n"));
        }
        let index = units.iter().position(|u| *u == reg["unit"].as_str().unwrap()).unwrap();
        let target = json!({ "name": reg["name"], "kind": [kind] });
        packages[index]["targets"].as_array_mut().unwrap().push(target);
      },
      | "kernel" => {},
      | other => panic!("unknown origin {other}"),
    }
    fs::write(dir.join("mbt-replays").join(file), row_of(reg).to_string()).unwrap();
  }
  fs::write(dir.join("absent.list"), absent).unwrap();
  fs::write(dir.join("malformed.list"), malformed).unwrap();
  fs::write(dir.join("unowned.list"), unowned).unwrap();
  let other_job = json!({ "job": "check", "step": "x", "target": "gone", "test": "t", "package": "fraktor-actor" });
  fs::write(dir.join("mbt-replays/other-job.json"), other_job.to_string()).unwrap();
  fs::write(dir.join("metadata.json"), json!({ "packages": packages }).to_string()).unwrap();
  script(&dir.join("bin/cargo"), "#!/bin/sh\n[ \"$1\" = metadata ] || exit 99\ncat metadata.json\n");
  script(&dir.join("bin/python3"), &FAKE_PYTHON.replace("@FAIL@", &(failing + 1).to_string()));
}

/// A wrapper that breaks the binary the way `mutant` names, written into `dir`, or the binary.
fn implementation(dir: &Path, mutant: Option<&str>) -> String {
  let Some(mutant) = mutant else {
    return bin();
  };
  let body = match mutant {
    // Accepts a fourth shard as the third.
    | "accepts_shard_four" => {
      r#"[ "$QUINT_SHARD" = 4 ] && export QUINT_SHARD=3
exec "$BIN" "$@""#
    },
    // Skips a registration whose target does not exist instead of failing.
    | "skips_missing_target" => {
      r#"while read -r f; do rm -f "mbt-replays/$f"; done < absent.list
exec "$BIN" "$@""#
    },
    // Skips a registration it cannot run as written instead of failing.
    | "skips_malformed" => {
      r#"while read -r f; do rm -f "mbt-replays/$f"; done < malformed.list
exec "$BIN" "$@""#
    },
    // Skips a registration of a package no shard owns instead of failing.
    | "skips_unowned" => {
      r#"while read -r f; do rm -f "mbt-replays/$f"; done < unowned.list
exec "$BIN" "$@""#
    },
    // Passes the words of a step as arguments of their own.
    | "splits_step" => r#"FAKE_SPLIT=1 exec "$BIN" "$@""#,
    // Runs every command and reports the failure only at the end.
    | "runs_after_failure" => {
      r#"FAKE_SWALLOW=1 "$BIN" "$@"
rc=$?
[ -f failed ] && exit 1
exit $rc"#
    },
    // Runs the suites of shard 3 in shard 1 as well.
    | "suite_in_two_shards" => {
      r#""$BIN" "$@" || exit $?
[ "$QUINT_SHARD" = 1 ] || exit 0
QUINT_SHARD=3 "$BIN" plan | grep -v -- --manifest-path | while IFS= read -r line; do
  if [ "$1" = plan ]; then printf '%s\n' "$line"; else python3 $line || exit 1; fi
done"#
    },
    // Names each integration test target twice.
    | "duplicates_target" => {
      r#"if [ "$1" = plan ]; then
  out=$("$BIN" plan); rc=$?
  [ -n "$out" ] && printf '%s\n' "$out" | sed 's/--test \([^ ]*\)/--test \1 --test \1/g'
  exit $rc
fi
FAKE_DUP=1 exec "$BIN" "$@""#
    },
    // Runs only the kernel command in shard 3, dropping the suites the shard owns.
    | "drops_owned_suites" => {
      r#"if [ "$QUINT_SHARD" = 3 ]; then
  if [ "$1" = plan ]; then
    out=$("$BIN" plan); rc=$?
    [ -n "$out" ] && printf '%s\n' "$out" | grep -- --manifest-path
    exit $rc
  fi
  FAKE_DROP_SUITES=1 exec "$BIN" "$@"
fi
exec "$BIN" "$@""#
    },
    // Exits 0 when the last command fails.
    | "swallows_last_failure" => {
      r#""$BIN" "$@"; rc=$?
if [ "$1" = run ] && [ $rc -ne 0 ] && [ -f calls.log ] && [ "$(wc -l < calls.log)" -eq "$("$BIN" plan | wc -l)" ]; then
  exit 0
fi
exit $rc"#
    },
    // Drops the features a suite's targets require.
    | "drops_features" => {
      r#"out=$("$BIN" "$@"); rc=$?
[ -n "$out" ] && printf '%s\n' "$out" | sed 's/ --features [^ ]*//'
exit $rc"#
    },
    // Skips the files `skip.list` names and reads a missing `mbt-replays/` as an empty one.
    | "skips_listed" => {
      r#"mkdir -p mbt-replays
while read -r f; do rm -f "mbt-replays/$f"; done < skip.list
exec "$BIN" "$@""#
    },
    | other => panic!("unknown mutant {other}"),
  };
  let path = dir.join("impl");
  script(&path, &format!("#!/bin/sh\nBIN='{}'\n{body}\n", bin()));
  path.display().to_string()
}

fn binary(program: &str, dir: &Path, mode: &str, shard: i64, shards: i64) -> Output {
  Command::new(program)
    .current_dir(dir)
    .env("PATH", format!("{}:/usr/bin:/bin", dir.join("bin").display()))
    .env_remove("FAKE_SWALLOW")
    .env_remove("FAKE_DUP")
    .env_remove("FAKE_SPLIT")
    .env_remove("FAKE_DROP_SUITES")
    .env("QUINT_SHARD", shard.to_string())
    .env("QUINT_SHARDS", shards.to_string())
    .arg(mode)
    .output()
    .unwrap()
}

/// The targets of one plan line, `None` for the kernel command. A step runs from `--step` to the
/// first `--`, so a step of several words is read whole.
fn picks_of(line: &str, libs: &[(String, String)]) -> Option<Vec<Pick>> {
  if line.contains("--manifest-path") {
    return None;
  }
  let args: Vec<&str> = line.split(' ').collect();
  let after = |flag: &str| args.iter().position(|a| *a == flag).map(|i| args[i + 1].to_string());
  let from = args.iter().position(|a| *a == "--step").unwrap() + 1;
  let to = from + args[from..].iter().position(|a| *a == "--").unwrap();
  let step = args[from..to].join(" ");
  let package = after("-p").unwrap();
  let unit = unit_of(&package).to_string();
  if args.contains(&"--lib") {
    let name = libs.iter().find(|(p, _)| *p == package).unwrap().1.clone();
    return Some(vec![(step, unit, true, name)]);
  }
  let names = args.windows(2).filter(|w| w[0] == "--test").map(|w| w[1].to_string());
  Some(names.map(|name| (step.clone(), unit.clone(), false, name)).collect())
}

fn expected_picks(state: &Value) -> Vec<Pick> {
  let pick = |p: &Value| {
    let text = |key: &str| p[key].as_str().unwrap().to_string();
    (text("step"), text("unit"), p["lib"].as_bool().unwrap(), text("name"))
  };
  let mut picks: Vec<Pick> = state["picks"].as_array().unwrap().iter().map(pick).collect();
  picks.sort();
  picks
}

/// The arguments of the commands the state's shard runs, in order: the kernel command, then one
/// command per step, package and kind, its targets named once each in name order.
fn expected_commands(state: &Value) -> Vec<Vec<String>> {
  if state["commands"] == 0 {
    return Vec::new();
  }
  let words = |text: &str| text.split(' ').map(str::to_string).collect::<Vec<_>>();
  let head = words("scripts/mbt_test_selection.py --job quint run --step");
  let mut kernel = head.clone();
  kernel.push(KERNEL_STEP.to_string());
  kernel.extend(words(&format!(
    "--shard {}/3 --unit-owner fraktor-actor=3 --unit-owner fraktor-testkit=1 -- cargo test --locked --manifest-path \
     {KERNEL_MANIFEST} --lib --no-default-features --features test-support,blocking-api _mbt_test:: -- --ignored",
    state["shard"]
  )));
  let mut commands = vec![kernel];
  let mut groups: BTreeMap<(String, &str, bool), BTreeSet<String>> = BTreeMap::new();
  for (step, unit, lib, name) in expected_picks(state) {
    groups.entry((step, package_of(&unit), lib)).or_default().insert(name);
  }
  for ((step, package, lib), names) in groups {
    let mut command = head.clone();
    command.push(step);
    command.extend(words(&format!("-- cargo test -p {package}")));
    if lib {
      command.extend(words("--lib _mbt_test::"));
    } else {
      for name in names {
        command.extend(["--test".to_string(), name]);
      }
    }
    command.extend(words("-- --ignored"));
    commands.push(command);
  }
  commands
}

fn domain_agrees(state: &Value, regs: &[Value], want: &[Pick]) -> bool {
  if state["commands"] == 0 {
    return true;
  }
  let shard = u32::try_from(state["shard"].as_i64().unwrap()).unwrap();
  regs.iter().all(|reg| {
    let unit = match reg["unit"].as_str().unwrap() {
      | "testkit" => Some(Package::Testkit),
      | "actor" => Some(Package::Actor),
      | "other" => None,
      | other => panic!("unknown unit {other}"),
    };
    let target = match reg["kind"].as_str().unwrap() {
      | "lib" => Target::Lib,
      | "test" => Target::Test,
      | "absent" => Target::Absent,
      | other => panic!("unknown kind {other}"),
    };
    let origin = match reg["origin"].as_str().unwrap() {
      | "kernel" => Origin::Kernel,
      | "malformed" => Origin::Malformed,
      | "package" => Origin::Package,
      | "otherStep" => Origin::OtherStep,
      | other => panic!("unknown origin {other}"),
    };
    let placement = place(Registration { origin, unit, target });
    let picked = want.iter().any(|p| p.3 == reg["name"].as_str().unwrap() && p.0 == reg["step"].as_str().unwrap());
    origin == Origin::Kernel || runs_on(placement, shard) == picked
  })
}

/// The first state whose observation differs, with the differing fields, replaying `mutant` or
/// the binary itself.
fn replay(mutant: Option<&str>) -> Result<(), (usize, Vec<&'static str>)> {
  let states: Vec<Value> = serde_json::from_str(include_str!("quint_mbt_shards.json")).unwrap();
  assert_eq!(states.len(), 15);
  for (step, expected) in states.iter().enumerate() {
    let regs: Vec<Value> = expected["regs"].as_array().unwrap().clone();
    let (shard, shards) = (expected["shard"].as_i64().unwrap(), expected["shards"].as_i64().unwrap());
    let dir = tempfile::tempdir().unwrap();
    workspace(dir.path(), &regs, expected["failing"].as_i64().unwrap());
    let program = implementation(dir.path(), mutant);
    let libs: Vec<(String, String)> = regs
      .iter()
      .filter(|r| r["kind"] == "lib" && r["origin"] == "package")
      .map(|r| (package_of(r["unit"].as_str().unwrap()).to_string(), r["name"].as_str().unwrap().to_string()))
      .collect();
    let plan = binary(&program, dir.path(), "plan", shard, shards);
    let lines: Vec<String> = String::from_utf8(plan.stdout).unwrap().lines().map(str::to_string).collect();
    let run = binary(&program, dir.path(), "run", shard, shards);
    let calls: Vec<Vec<String>> = fs::read_to_string(dir.path().join("calls.log"))
      .unwrap_or_default()
      .lines()
      .map(|call| call.trim_end_matches('\t').split('\t').map(str::to_string).collect())
      .collect();
    let want_commands = expected_commands(expected);
    let want_lines: Vec<String> = want_commands.iter().map(|command| command.join(" ")).collect();
    assert_eq!(i64::try_from(want_commands.len()).unwrap(), expected["commands"].as_i64().unwrap(), "state {step}");
    let picks: Vec<Pick> = lines.iter().filter_map(|line| picks_of(line, &libs)).flatten().collect();
    let unique: BTreeSet<Pick> = picks.iter().cloned().collect();
    let want = expected_picks(expected);
    let mut diverged = Vec::new();
    if i64::from(run.status.code().unwrap()) != expected["exit"].as_i64().unwrap() {
      diverged.push("exit");
    }
    if i64::try_from(calls.len()).unwrap() != expected["ran"].as_i64().unwrap() {
      diverged.push("ran");
    }
    if lines != want_lines {
      diverged.push("plan");
    }
    if calls.len() > want_commands.len() || calls.iter().zip(&want_commands).any(|(call, want)| call != want) {
      diverged.push("order");
    }
    if unique.iter().cloned().collect::<Vec<_>>() != want {
      diverged.push("picks");
    }
    if unique.len() != picks.len() {
      diverged.push("duplicate");
    }
    if !domain_agrees(expected, &regs, &want) {
      diverged.push("domain");
    }
    if !diverged.is_empty() {
      return Err((step, diverged));
    }
  }
  Ok(())
}

#[test]
fn quint_mbt_shards_replays() {
  assert_eq!(replay(None), Ok(()));
}

#[test]
fn rejects_quint_mbt_shards_mutants() {
  for (mutant, expected) in [
    ("accepts_shard_four", (7, vec!["exit", "ran", "plan", "order", "picks"])),
    ("skips_missing_target", (5, vec!["exit", "ran", "plan", "order", "picks"])),
    ("skips_malformed", (13, vec!["exit", "ran", "plan", "order"])),
    ("skips_unowned", (14, vec!["exit", "ran", "plan", "order", "picks"])),
    ("splits_step", (0, vec!["order"])),
    ("runs_after_failure", (9, vec!["ran"])),
    ("suite_in_two_shards", (0, vec!["ran", "plan", "order", "picks"])),
    ("duplicates_target", (2, vec!["plan", "order", "duplicate"])),
    ("drops_owned_suites", (2, vec!["ran", "plan", "picks"])),
    ("swallows_last_failure", (12, vec!["exit"])),
  ] {
    assert_eq!(replay(Some(mutant)), Err(expected), "mutant {mutant}");
  }
}

/// Each registration the command cannot run as written, as `(file stem, contents, reason)`.
fn malformed_cases() -> Vec<(&'static str, String, &'static str)> {
  let quint = |extra: Value| {
    let mut row = json!({ "job": "quint", "step": "s", "target": "ask", "test": "t" });
    for (key, value) in extra.as_object().unwrap() {
      if value.is_null() {
        row.as_object_mut().unwrap().remove(key);
      } else {
        row[key] = value.clone();
      }
    }
    row.to_string()
  };
  let kernel = |key: &str, value: &str| {
    let mut row =
      json!({ "job": "quint", "step": KERNEL_STEP, "target": KERNEL_TARGET, "test": "t", "manifest": KERNEL_MANIFEST });
    row[key] = json!(value);
    row.to_string()
  };
  vec![
    ("unknown-job", quint(json!({ "job": "nightly", "package": "fraktor-actor" })), "names job `nightly`"),
    ("no-job", quint(json!({ "job": null, "package": "fraktor-actor" })), "has no string `job`"),
    ("no-test", quint(json!({ "test": null, "package": "fraktor-actor" })), "has no string `step`, `target` or `test`"),
    (
      "number-step",
      quint(json!({ "step": 3, "package": "fraktor-actor" })),
      "has no string `step`, `target` or `test`",
    ),
    ("no-source", quint(json!({})), "must name exactly one of a string `package` and `manifest`"),
    (
      "both-sources",
      quint(json!({ "package": "fraktor-actor", "manifest": KERNEL_MANIFEST })),
      "must name exactly one of a string `package` and `manifest`",
    ),
    ("other-manifest", kernel("manifest", "tools/xtask/Cargo.toml"), "names a manifest other than"),
    ("kernel-target-gone", kernel("target", "gone"), "names a manifest other than"),
    ("kernel-other-step", kernel("step", "other"), "names a manifest other than"),
    ("not-object", "[]".to_string(), "is not a JSON object"),
  ]
}

/// Adds the case to a valid shard 3 workspace and runs every mode, failing on the first mode that
/// does not exit 1 naming the file, prints a plan or runs a command.
fn fails_closed(program_of: impl Fn(&Path) -> String, stem: &str, text: &str, reason: &str) -> Result<(), String> {
  let states: Vec<Value> = serde_json::from_str(include_str!("quint_mbt_shards.json")).unwrap();
  for mode in ["plan", "run", "check-selection"] {
    let dir = tempfile::tempdir().unwrap();
    workspace(dir.path(), states[2]["regs"].as_array().unwrap(), -1);
    fs::write(dir.path().join(format!("mbt-replays/{stem}.json")), text).unwrap();
    fs::write(dir.path().join("malformed.list"), format!("{stem}.json\n")).unwrap();
    let output = binary(&program_of(dir.path()), dir.path(), mode, 3, 3);
    let stderr = String::from_utf8_lossy(&output.stderr);
    if output.status.code() != Some(1) {
      return Err(format!("{stem} {mode}: exit {:?}", output.status.code()));
    }
    if !stderr.contains(&format!("{stem}: ")) || !stderr.contains(reason) {
      return Err(format!("{stem} {mode}: stderr {stderr:?}"));
    }
    if !output.stdout.is_empty() || dir.path().join("calls.log").exists() {
      return Err(format!("{stem} {mode}: ran or printed"));
    }
  }
  Ok(())
}

#[test]
fn every_malformed_registration_fails_closed() {
  for (stem, text, reason) in malformed_cases() {
    assert_eq!(fails_closed(|_| bin(), stem, &text, reason), Ok(()));
  }
}

#[test]
fn a_binary_that_skips_malformed_registrations_fails_the_check() {
  for (stem, text, reason) in malformed_cases() {
    let result = fails_closed(|dir| implementation(dir, Some("skips_malformed")), stem, &text, reason);
    assert_eq!(result, Err(format!("{stem} plan: exit Some(0)")));
  }
}

/// Runs every mode on shard `shard` of a workspace holding `regs`, after `setup`, and fails on the
/// first mode that does not exit 1 with `reason` on stderr, or that prints a plan or runs a
/// command.
fn rejected_in_every_mode(
  program_of: impl Fn(&Path) -> String,
  regs: &[Value],
  shard: i64,
  setup: impl Fn(&Path),
  reason: &str,
) -> Result<(), String> {
  for mode in ["plan", "run", "check-selection"] {
    let dir = tempfile::tempdir().unwrap();
    workspace(dir.path(), regs, -1);
    fs::write(dir.path().join("skip.list"), "").unwrap();
    setup(dir.path());
    let output = binary(&program_of(dir.path()), dir.path(), mode, shard, 3);
    for file in ["broken.json", "locked.json"] {
      let path = dir.path().join("mbt-replays").join(file);
      if path.exists() {
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
      }
    }
    let stderr = String::from_utf8_lossy(&output.stderr);
    if output.status.code() != Some(1) {
      return Err(format!("{mode}: exit {:?}", output.status.code()));
    }
    if !stderr.contains(reason) {
      return Err(format!("{mode}: stderr {stderr:?}"));
    }
    if !output.stdout.is_empty() || dir.path().join("calls.log").exists() {
      return Err(format!("{mode}: ran or printed"));
    }
  }
  Ok(())
}

/// One input the command cannot read: its name, the setup that breaks it and the reason printed.
type UnreadableCase = (&'static str, fn(&Path), &'static str);

/// Each input the command cannot read, as `(name, setup, reason)`. The setup names the file it
/// breaks in `skip.list`.
fn unreadable_cases() -> Vec<UnreadableCase> {
  vec![
    (
      "unparsable",
      |dir| {
        fs::write(dir.join("mbt-replays/broken.json"), "{").unwrap();
        fs::write(dir.join("skip.list"), "broken.json\n").unwrap();
      },
      "cannot parse mbt-replays/broken.json:",
    ),
    (
      "unreadable",
      |dir| {
        let path = dir.join("mbt-replays/locked.json");
        fs::write(&path, "{}").unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o000)).unwrap();
        fs::write(dir.join("skip.list"), "locked.json\n").unwrap();
      },
      "cannot read mbt-replays/locked.json:",
    ),
    ("no directory", |dir| fs::remove_dir_all(dir.join("mbt-replays")).unwrap(), "cannot read mbt-replays:"),
  ]
}

#[test]
fn unreadable_inputs_fail_closed() {
  for (name, setup, reason) in unreadable_cases() {
    assert_eq!(rejected_in_every_mode(|_| bin(), &[], 3, setup, reason), Ok(()), "{name}");
  }
}

#[test]
fn a_binary_that_skips_unreadable_inputs_fails_the_check() {
  for (name, setup, reason) in unreadable_cases() {
    let result = rejected_in_every_mode(|dir| implementation(dir, Some("skips_listed")), &[], 3, setup, reason);
    assert_eq!(result, Err("plan: exit Some(0)".to_string()), "{name}");
  }
}

/// The missing target and unowned package states of the spec, with the wrapper that skips them.
fn rejected_states() -> Vec<(usize, &'static str, &'static str)> {
  vec![
    (5, "skips_missing_target", "cargo metadata reports no target"),
    (6, "skips_missing_target", "cargo metadata reports no target"),
    (14, "skips_unowned", "no shard owns package"),
  ]
}

#[test]
fn missing_and_unowned_registrations_fail_in_every_mode() {
  let states: Vec<Value> = serde_json::from_str(include_str!("quint_mbt_shards.json")).unwrap();
  for (index, _, reason) in rejected_states() {
    let state = &states[index];
    let regs = state["regs"].as_array().unwrap();
    let result = rejected_in_every_mode(|_| bin(), regs, state["shard"].as_i64().unwrap(), |_| {}, reason);
    assert_eq!(result, Ok(()), "state {index}");
  }
}

#[test]
fn a_binary_that_skips_missing_or_unowned_registrations_fails_the_check() {
  let states: Vec<Value> = serde_json::from_str(include_str!("quint_mbt_shards.json")).unwrap();
  for (index, mutant, reason) in rejected_states() {
    let state = &states[index];
    let regs = state["regs"].as_array().unwrap();
    let program_of = |dir: &Path| implementation(dir, Some(mutant));
    let result = rejected_in_every_mode(program_of, regs, state["shard"].as_i64().unwrap(), |_| {}, reason);
    assert_eq!(result, Err("plan: exit Some(0)".to_string()), "state {index}");
  }
}

/// A registration of the other step's step and package with another target of that package.
fn another_target_of_the_other_step(dir: &Path) {
  let row = json!({ "job": "quint", "step": OTHER_STEP, "package": "fraktor-testkit-typed", "target": "typed_supervision", "test": "t" });
  fs::write(dir.join("mbt-replays/typed-supervision.json"), row.to_string()).unwrap();
  fs::write(dir.join("skip.list"), "typed-supervision.json\n").unwrap();
  let path = dir.join("metadata.json");
  let mut metadata: Value = serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
  for package in metadata["packages"].as_array_mut().unwrap() {
    if package["name"] == "fraktor-testkit-typed" {
      package["targets"].as_array_mut().unwrap().push(json!({ "name": "typed_supervision", "kind": ["test"] }));
    }
  }
  fs::write(&path, metadata.to_string()).unwrap();
}

#[test]
fn the_other_step_covers_only_its_own_target() {
  let states: Vec<Value> = serde_json::from_str(include_str!("quint_mbt_shards.json")).unwrap();
  let regs = states[0]["regs"].as_array().unwrap();
  let reason =
    "typed-supervision: no shard owns package `fraktor-testkit-typed` and no other step of ci.yml replays its \
                target `typed_supervision` under step `Typed delivery MBT`";
  assert_eq!(rejected_in_every_mode(|_| bin(), regs, 1, another_target_of_the_other_step, reason), Ok(()));
  let skipping = |dir: &Path| implementation(dir, Some("skips_listed"));
  let result = rejected_in_every_mode(skipping, regs, 1, another_target_of_the_other_step, reason);
  assert_eq!(result, Err("plan: exit Some(0)".to_string()));
}

/// The second plan line of shard 3 when the target `ask` requires `tokio` and `std`.
fn plan_with_required_features(program_of: impl Fn(&Path) -> String) -> Option<String> {
  let states: Vec<Value> = serde_json::from_str(include_str!("quint_mbt_shards.json")).unwrap();
  let dir = tempfile::tempdir().unwrap();
  workspace(dir.path(), states[2]["regs"].as_array().unwrap(), -1);
  let path = dir.path().join("metadata.json");
  let mut metadata: Value = serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
  for package in metadata["packages"].as_array_mut().unwrap() {
    for target in package["targets"].as_array_mut().unwrap() {
      if target["name"] == "ask" {
        target["required-features"] = json!(["tokio", "std"]);
      }
    }
  }
  fs::write(&path, metadata.to_string()).unwrap();
  let output = binary(&program_of(dir.path()), dir.path(), "plan", 3, 3);
  assert_eq!(output.status.code(), Some(0));
  String::from_utf8(output.stdout).unwrap().lines().nth(1).map(str::to_string)
}

#[test]
fn passes_the_required_features_of_its_targets() {
  let with_features = "scripts/mbt_test_selection.py --job quint run --step ask MBT -- cargo test -p fraktor-actor \
                       --features std,tokio --test ask -- --ignored";
  assert_eq!(plan_with_required_features(|_| bin()).as_deref(), Some(with_features));
  let dropped = plan_with_required_features(|dir| implementation(dir, Some("drops_features")));
  assert_eq!(
    dropped.as_deref(),
    Some("scripts/mbt_test_selection.py --job quint run --step ask MBT -- cargo test -p fraktor-actor --test ask -- --ignored")
  );
  assert_ne!(dropped.as_deref(), Some(with_features));
}

#[test]
fn rejects_usage_errors_without_running_anything() {
  let dir = tempfile::tempdir().unwrap();
  workspace(dir.path(), &[], -1);
  for args in [&[][..], &["build"][..], &["run", "extra"][..]] {
    let output = Command::new(bin())
      .current_dir(dir.path())
      .env("PATH", format!("{}:/usr/bin:/bin", dir.path().join("bin").display()))
      .env("QUINT_SHARD", "1")
      .env("QUINT_SHARDS", "3")
      .args(args)
      .output()
      .unwrap();
    assert_eq!(output.status.code(), Some(2), "{args:?}");
    assert_eq!(
      String::from_utf8_lossy(&output.stderr),
      "quint-mbt-shards: usage: quint-mbt-shards plan | run | check-selection\n"
    );
    assert!(!dir.path().join("calls.log").exists(), "{args:?}");
  }
}

#[test]
fn check_selection_runs_the_selection_check_of_the_shard() {
  let dir = tempfile::tempdir().unwrap();
  workspace(dir.path(), &[], -1);
  let output = binary(&bin(), dir.path(), "check-selection", 2, 3);
  assert_eq!(output.status.code(), Some(0));
  assert_eq!(
    fs::read_to_string(dir.path().join("calls.log")).unwrap(),
    "scripts/mbt_test_selection.py\t--job\tquint\tcheck\t--shard\t2/3\t--unit-owner\tfraktor-actor=3\t--unit-owner\tfraktor-testkit=1\t\n"
  );
}

#[test]
fn rejects_a_shard_written_otherwise() {
  let dir = tempfile::tempdir().unwrap();
  workspace(dir.path(), &[], -1);
  for (shard, shards) in [("01", "3"), ("1", "03"), ("", "3"), ("1", "")] {
    let output = Command::new(bin())
      .current_dir(dir.path())
      .env("PATH", format!("{}:/usr/bin:/bin", dir.path().join("bin").display()))
      .env("QUINT_SHARD", shard)
      .env("QUINT_SHARDS", shards)
      .arg("run")
      .output()
      .unwrap();
    assert_eq!(output.status.code(), Some(1), "{shard}/{shards}");
    assert_eq!(
      String::from_utf8_lossy(&output.stderr),
      format!("QUINT_SHARD and QUINT_SHARDS must name one of the 3 shards (got '{shard}' and '{shards}')\n")
    );
    assert!(!dir.path().join("calls.log").exists());
  }
}
