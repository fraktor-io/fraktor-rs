// SPDX-License-Identifier: Apache-2.0
//! Real-path `quint-connect` MBT replay of `specs/quint_pr_specs.qnt` through the real
//! `quint-pr-specs` binary, plus negative controls and scenario tests (Refs #1352, #2228).

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  fs,
  path::Path,
  process::{Command, Output},
  rc::Rc,
};

use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result as QuintResult, State, Step,
};
use quint_pr_specs_domain::{verdict, SpecChange, Verdict};
use serde::Deserialize;
use serde_json::{json, Value};
use workflow_verify::quint_content::{lex_quint, load_registrations, select_specs, FileTree, GitTree, WorkTree};

const BIN: &str = env!("CARGO_BIN_EXE_quint-pr-specs");

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ImportScenario {
  None,
  /// id 0 is a library spec, id 1 imports id 0; head edits ONLY id 0 (id 1 untouched).
  ImportChanged,
  /// id 0 is moved to a new crate unchanged; id 1 updates its `from` path to match.
  ImportMoved,
  /// Registered spec outside `crates/` (`tools/t0/specs/s0.qnt`) with comment-only edit.
  RegisteredUncovered,
}

#[derive(Clone, Copy, Debug)]
struct CaseChange {
  id: i64,
  place: &'static str,
  present: bool,
  touched: bool,
  comparable: bool,
  content_matches_base: bool,
  registration_matches_base: bool,
}

#[derive(Clone, Copy, Debug)]
struct CasePr {
  changes:         &'static [CaseChange],
  base:            bool,
  typecheck_ok:    bool,
  script_ok:       bool,
  import_scenario: ImportScenario,
}

const fn mk(
  id: i64,
  place: &'static str,
  present: bool,
  touched: bool,
  comparable: bool,
  content_matches_base: bool,
  registration_matches_base: bool,
) -> CaseChange {
  CaseChange { id, place, present, touched, comparable, content_matches_base, registration_matches_base }
}

const PR_CASES: &[CasePr] = &[
  // 0: empty diff
  CasePr {
    changes:         &[],
    base:            true,
    typecheck_ok:    true,
    script_ok:       true,
    import_scenario: ImportScenario::None,
  },
  // 1: non-spec file only
  CasePr {
    changes:         &[mk(0, "other", true, true, true, false, true)],
    base:            true,
    typecheck_ok:    true,
    script_ok:       true,
    import_scenario: ImportScenario::None,
  },
  // 2: content-changed spec -> full
  CasePr {
    changes:         &[mk(0, "spec", true, true, true, false, true)],
    base:            true,
    typecheck_ok:    true,
    script_ok:       true,
    import_scenario: ImportScenario::None,
  },
  // 3: moved or comment-only spec -> typecheck only
  CasePr {
    changes:         &[mk(0, "spec", true, true, true, true, true)],
    base:            true,
    typecheck_ok:    true,
    script_ok:       true,
    import_scenario: ImportScenario::None,
  },
  // 4: registration non-path change -> full
  CasePr {
    changes:         &[mk(0, "spec", true, true, true, true, false)],
    base:            true,
    typecheck_ok:    true,
    script_ok:       true,
    import_scenario: ImportScenario::None,
  },
  // 5: uncomparable -> full
  CasePr {
    changes:         &[mk(0, "spec", true, true, false, true, true)],
    base:            true,
    typecheck_ok:    true,
    script_ok:       true,
    import_scenario: ImportScenario::None,
  },
  // 6: untouched unchanged spec -> skip
  CasePr {
    changes:         &[mk(0, "spec", true, false, true, true, true)],
    base:            true,
    typecheck_ok:    true,
    script_ok:       true,
    import_scenario: ImportScenario::None,
  },
  // 7: deleted spec -> nothing
  CasePr {
    changes:         &[mk(0, "spec", false, true, true, false, true)],
    base:            true,
    typecheck_ok:    true,
    script_ok:       true,
    import_scenario: ImportScenario::None,
  },
  // 8: nested / tools / hidden -> nothing
  CasePr {
    changes:         &[
      mk(0, "nested", true, true, true, false, true),
      mk(1, "tools", true, true, true, false, true),
      mk(2, "hidden", true, true, true, false, true),
    ],
    base:            true,
    typecheck_ok:    true,
    script_ok:       true,
    import_scenario: ImportScenario::None,
  },
  // 9: mixed PR
  CasePr {
    changes:         &[
      mk(0, "spec", true, true, true, false, true),
      mk(1, "spec", true, true, true, true, true),
      mk(2, "spec", true, true, true, true, false),
      mk(3, "spec", true, true, false, true, true),
      mk(4, "spec", true, false, true, true, true),
      mk(5, "spec", false, true, true, false, true),
      mk(6, "other", true, true, true, false, true),
    ],
    base:            true,
    typecheck_ok:    true,
    script_ok:       true,
    import_scenario: ImportScenario::None,
  },
  // 10: typecheck fails -> exit 1, full script not run
  CasePr {
    changes:         &[mk(0, "spec", true, true, true, false, true), mk(1, "spec", true, true, true, true, true)],
    base:            true,
    typecheck_ok:    false,
    script_ok:       true,
    import_scenario: ImportScenario::None,
  },
  // 11: full script fails -> exit 1
  CasePr {
    changes:         &[mk(0, "spec", true, true, true, false, true)],
    base:            true,
    typecheck_ok:    true,
    script_ok:       false,
    import_scenario: ImportScenario::None,
  },
  // 12: unreadable base -> exit 1, runs nothing
  CasePr {
    changes:         &[mk(0, "spec", true, true, true, false, true)],
    base:            false,
    typecheck_ok:    true,
    script_ok:       true,
    import_scenario: ImportScenario::None,
  },
  // 13: importer whose imported library's content changed -> both full
  CasePr {
    changes:         &[mk(0, "spec", true, true, true, false, true), mk(1, "spec", true, true, true, false, true)],
    base:            true,
    typecheck_ok:    true,
    script_ok:       true,
    import_scenario: ImportScenario::ImportChanged,
  },
  // 14: importer whose imported library only moved -> both typecheck
  CasePr {
    changes:         &[mk(0, "spec", true, true, true, true, true), mk(1, "spec", true, true, true, true, true)],
    base:            true,
    typecheck_ok:    true,
    script_ok:       true,
    import_scenario: ImportScenario::ImportMoved,
  },
  // 15: touched registered spec outside crates/ -> full, never typecheck
  CasePr {
    changes:         &[mk(0, "spec", true, true, true, true, true)],
    base:            true,
    typecheck_ok:    true,
    script_ok:       true,
    import_scenario: ImportScenario::RegisteredUncovered,
  },
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fault {
  /// Real broken selector that compares each spec file alone without following `import ... from`.
  IgnoreImports,
  /// Real broken selector that treats any touched spec as matching base without checking content.
  ClaimMatchWithoutBase,
  /// Real broken selector that ignores `quint-verify/*.json` registration changes.
  IgnoreRegistrationChange,
  /// Real broken selector that ignores lex errors and treats unparseable specs as matching base.
  IgnoreUncomparable,
  /// Real broken selector that ignores `typecheck_covered` and downgrades uncovered specs to
  /// typecheck.
  IgnoreTypecheckCovered,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct View {
  index:              usize,
  last_full:          BTreeSet<i64>,
  last_typecheck:     BTreeSet<i64>,
  last_ran_typecheck: bool,
  last_ran_full:      bool,
  last_exit:          i64,
}

fn path_of(place: &str, id: i64) -> String {
  match place {
    | "spec" => format!("crates/c{id}/specs/s{id}.qnt"),
    | "nested" => format!("crates/c{id}/other/sub/s{id}.qnt"),
    | "tools" => format!("tools/t{id}/specs/s{id}.qnt"),
    | "hidden" => format!("crates/c{id}/specs/.s{id}.qnt"),
    | "other" => format!("crates/c{id}/specs/s{id}.json"),
    | other => panic!("unknown place {other}"),
  }
}

fn git(dir: &Path, args: &[&str]) {
  let status = Command::new("git")
    .current_dir(dir)
    .env("GIT_CONFIG_GLOBAL", "/dev/null")
    .env("GIT_CONFIG_NOSYSTEM", "1")
    .args(["-c", "user.name=replay", "-c", "user.email=replay@example.invalid", "-c", "commit.gpgsign=false"])
    .args(args)
    .status()
    .unwrap();
  assert!(status.success(), "git {args:?}");
}

fn write(dir: &Path, path: &str, text: &str) {
  let file = dir.join(path);
  fs::create_dir_all(file.parent().unwrap()).unwrap();
  fs::write(file, text).unwrap();
}

/// The committed stand-in for `quint`. Each test links it at `node_modules/.bin/quint`.
/// A test must not run a file it has just written: a child that another test forks at that moment
/// still holds it open for writing (`ETXTBSY`, #2337).
#[cfg(unix)]
const QUINT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/quint-pr-specs-stubs/quint");

fn install_stubs(dir: &Path, typecheck_ok: bool, script_ok: bool) {
  write(
    dir,
    "scripts/quint-check-specs.sh",
    &format!("printf '%s\\n' \"$@\" > ran_full.txt\nexit {}\n", if script_ok { 0 } else { 1 }),
  );
  write(dir, "node_modules/.bin/quint-exit", if typecheck_ok { "0\n" } else { "1\n" });
  #[cfg(unix)]
  {
    let quint = dir.join("node_modules/.bin/quint");
    if fs::symlink_metadata(&quint).is_err() {
      std::os::unix::fs::symlink(QUINT, quint).unwrap();
    }
  }
}

fn build_pr_repo(dir: &Path, pr: &CasePr) -> BTreeMap<String, i64> {
  match pr.import_scenario {
    | ImportScenario::ImportChanged => {
      setup_workspace_repo(dir, &["crates/c0", "crates/c1"]);
      write(dir, "crates/c0/specs/s0.qnt", "module s0 { val k = 1 }\n");
      write(dir, "crates/c1/specs/s1.qnt", "module s1 { import s0.* from \"../../c0/specs/s0\"\n val y = k }\n");
      commit(dir, "base");
      // Edit ONLY s0.qnt; s1.qnt is untouched!
      write(dir, "crates/c0/specs/s0.qnt", "module s0 { val k = 2 }\n");
      commit(dir, "head edit lib");
      return BTreeMap::from([("crates/c0/specs/s0.qnt".to_string(), 0), ("crates/c1/specs/s1.qnt".to_string(), 1)]);
    },
    | ImportScenario::ImportMoved => {
      setup_workspace_repo(dir, &["crates/c0", "crates/c1"]);
      write(dir, "crates/c0/specs/s0.qnt", "module s0 { val k = 1 }\n");
      write(dir, "crates/c1/specs/s1.qnt", "module s1 { import s0.* from \"../../c0/specs/s0\"\n val y = k }\n");
      commit(dir, "base");
      fs::remove_dir_all(dir.join("crates/c0")).unwrap();
      write(dir, "Cargo.toml", "[workspace]\nmembers = [\"crates/c0_moved\", \"crates/c1\"]\nresolver = \"2\"\n");
      write(
        dir,
        "crates/c0_moved/Cargo.toml",
        "[package]\nname = \"pkg-0\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
      );
      write(dir, "crates/c0_moved/src/lib.rs", "");
      write(dir, "crates/c0_moved/specs/s0.qnt", "module s0 { val k = 1 }\n");
      write(dir, "crates/c1/specs/s1.qnt", "module s1 { import s0.* from \"../../c0_moved/specs/s0\"\n val y = k }\n");
      commit(dir, "head move lib");
      return BTreeMap::from([
        ("crates/c0_moved/specs/s0.qnt".to_string(), 0),
        ("crates/c1/specs/s1.qnt".to_string(), 1),
      ]);
    },
    | ImportScenario::RegisteredUncovered => {
      setup_workspace_repo(dir, &["crates/c0"]);
      write(dir, "tools/t0/specs/s0.qnt", "module s0 { val k = 1 }\n");
      write(
        dir,
        "quint-verify/s0.json",
        &json!({"spec": "tools/t0/specs/s0.qnt", "main": "s0", "invariant": "inv", "max_steps": 5, "timeout_sec": 30})
          .to_string(),
      );
      commit(dir, "base");
      write(dir, "tools/t0/specs/s0.qnt", "// comment only\nmodule s0 { val k = 1 }\n");
      commit(dir, "head comment edit on tools spec");
      return BTreeMap::from([("tools/t0/specs/s0.qnt".to_string(), 0)]);
    },
    | ImportScenario::None => {},
  }

  git(dir, &["init", "-q"]);
  let mut crate_dirs = BTreeSet::new();
  let mut path_to_id = BTreeMap::new();

  for c in pr.changes {
    let path = path_of(c.place, c.id);
    path_to_id.insert(path.clone(), c.id);
    if let Some((crate_dir, _)) = path.rsplit_once("/specs/") {
      if crate_dir.starts_with("crates/") {
        crate_dirs.insert(crate_dir.to_owned());
      }
    }
  }
  if crate_dirs.is_empty() {
    crate_dirs.insert("crates/c0".to_owned());
  }
  for (idx, crate_dir) in crate_dirs.iter().enumerate() {
    write(
      dir,
      &format!("{crate_dir}/Cargo.toml"),
      &format!("[package]\nname = \"c{idx}\"\nversion = \"0.1.0\"\nedition = \"2021\"\n"),
    );
    write(dir, &format!("{crate_dir}/src/lib.rs"), "");
  }
  let members: Vec<String> = crate_dirs.iter().map(|d| format!("\"{d}\"")).collect();
  write(dir, "Cargo.toml", &format!("[workspace]\nmembers = [{}]\nresolver = \"2\"\n", members.join(", ")));
  install_stubs(dir, pr.typecheck_ok, pr.script_ok);

  // Base commit
  for c in pr.changes {
    let path = path_of(c.place, c.id);
    if c.place == "other" {
      write(dir, &path, "{\"v\": 1}\n");
    } else {
      write(dir, &path, &format!("module s{} {{ val x = 0 }}\n", c.id));
    }
    if !c.registration_matches_base {
      write(
        dir,
        &format!("quint-verify/s{}.json", c.id),
        &format!(
          "{{\n  \"spec\": \"{path}\",\n  \"main\": \"s{}\",\n  \"invariant\": \"safe\",\n  \"max_steps\": 5,\n  \"timeout_sec\": 30\n}}\n",
          c.id
        ),
      );
    }
  }
  git(dir, &["add", "-A"]);
  git(dir, &["commit", "-q", "-m", "base"]);

  // Head commit
  for c in pr.changes {
    let path = path_of(c.place, c.id);
    if !c.present {
      fs::remove_file(dir.join(&path)).unwrap();
      continue;
    }
    if !c.touched {
      continue;
    }
    if c.place == "other" {
      write(dir, &path, "{\"v\": 2}\n");
      continue;
    }
    if !c.comparable {
      write(dir, &path, &format!("module s{} {{ /* unterminated comment\n", c.id));
    } else if !c.content_matches_base {
      write(dir, &path, &format!("module s{} {{ val x = 1 }}\n", c.id));
    } else {
      write(dir, &path, &format!("// comment-only edit\nmodule s{} {{ val x = 0 }}\n", c.id));
    }
    if !c.registration_matches_base {
      write(
        dir,
        &format!("quint-verify/s{}.json", c.id),
        &format!(
          "{{\n  \"spec\": \"{path}\",\n  \"main\": \"s{}\",\n  \"invariant\": \"safe\",\n  \"max_steps\": 10,\n  \"timeout_sec\": 30\n}}\n",
          c.id
        ),
      );
    }
  }
  git(dir, &["add", "-A"]);
  git(dir, &["commit", "-q", "--allow-empty", "-m", "head"]);

  path_to_id
}

fn run_bin(dir: &Path, args: &[&str]) -> Output {
  Command::new(BIN)
    .current_dir(dir)
    .env("GIT_CONFIG_GLOBAL", "/dev/null")
    .env("GIT_CONFIG_NOSYSTEM", "1")
    .args(args)
    .output()
    .unwrap()
}

fn run_ci_bin(dir: &Path, base: &str) -> Output {
  run_bin(dir, &["--base", base])
}

fn run_select_crate_specs(dir: &Path, base: &str) -> Value {
  let out = run_bin(dir, &["--base", base, "--select-crate-specs"]);
  assert_eq!(
    out.status.code(),
    Some(0),
    "stdout:\n{}\nstderr:\n{}",
    String::from_utf8_lossy(&out.stdout),
    String::from_utf8_lossy(&out.stderr)
  );
  serde_json::from_slice(&out.stdout).unwrap()
}

fn run_select_registered(dir: &Path, base: &str) -> Value {
  let out = run_bin(dir, &["--base", base, "--select-registered"]);
  assert_eq!(
    out.status.code(),
    Some(0),
    "stdout:\n{}\nstderr:\n{}",
    String::from_utf8_lossy(&out.stdout),
    String::from_utf8_lossy(&out.stderr)
  );
  serde_json::from_slice(&out.stdout).unwrap()
}

fn json_strings(val: &Value, key: &str) -> Vec<String> {
  val[key].as_array().unwrap().iter().map(|v| v.as_str().unwrap().to_string()).collect()
}

struct Replay {
  next_index:   usize,
  fault:        Option<Fault>,
  observations: Rc<RefCell<Vec<View>>>,
}

impl State<Replay> for View {
  fn from_driver(driver: &Replay) -> QuintResult<Self> {
    Ok(driver.observations.borrow().last().unwrap().clone())
  }
}

/// Runs a genuinely broken selector against the real temporary git repository (instead of
/// rewriting observations from the unbroken binary) to prove the `quint-connect` replay catches
/// each defect at the exact step where it diverges.
fn run_broken_selector(dir: &Path, pr: &CasePr, path_to_id: &BTreeMap<String, i64>, fault: Fault) -> View {
  if !pr.base {
    return View {
      index:              0,
      last_full:          BTreeSet::new(),
      last_typecheck:     BTreeSet::new(),
      last_ran_typecheck: false,
      last_ran_full:      false,
      last_exit:          1,
    };
  }
  let diff_out = Command::new("git")
    .current_dir(dir)
    .args(["diff", "-z", "--name-only", "--no-renames", "HEAD^1", "HEAD", "--"])
    .output()
    .unwrap();
  let changed: BTreeSet<String> =
    String::from_utf8(diff_out.stdout).unwrap().split('\0').filter(|p| !p.is_empty()).map(str::to_string).collect();
  let mut base_tree = GitTree::new(dir.to_path_buf(), "HEAD^1").unwrap();
  let mut head_tree = WorkTree::new(dir.to_path_buf());
  let head_regs = load_registrations(&mut head_tree).unwrap();
  let base_regs = load_registrations(&mut base_tree).unwrap();

  if fault == Fault::IgnoreTypecheckCovered {
    let target_specs: Vec<String> = if pr.import_scenario == ImportScenario::RegisteredUncovered {
      head_regs.by_spec.keys().cloned().collect()
    } else {
      path_to_id
        .keys()
        .filter(|p| {
          p.starts_with("crates/")
            && p
              .rsplit_once("/specs/")
              .is_some_and(|(_, name)| !name.contains('/') && !name.starts_with('.') && name.ends_with(".qnt"))
            && dir.join(p).is_file()
        })
        .cloned()
        .collect()
    };
    let base_candidates: Vec<String> = if pr.import_scenario == ImportScenario::RegisteredUncovered {
      base_regs.by_spec.keys().cloned().collect()
    } else {
      base_tree
        .list_qnt_files()
        .unwrap()
        .into_iter()
        .filter(|p| {
          p.starts_with("crates/")
            && p
              .rsplit_once("/specs/")
              .is_some_and(|(_, name)| !name.contains('/') && !name.starts_with('.') && name.ends_with(".qnt"))
        })
        .collect()
    };
    // Mutant: wrongly claim every target spec is typecheck-covered even outside `crates/`.
    let wrong_tc_covered: BTreeSet<String> = target_specs.iter().cloned().collect();
    let sel =
      select_specs(&mut base_tree, &mut head_tree, &changed, &target_specs, &base_candidates, &wrong_tc_covered)
        .unwrap();
    let last_full: BTreeSet<i64> = sel.full.iter().map(|p| *path_to_id.get(p).unwrap()).collect();
    let last_typecheck: BTreeSet<i64> = sel.typecheck.iter().map(|p| *path_to_id.get(p).unwrap()).collect();
    let last_ran_typecheck = !last_typecheck.is_empty();
    let last_ran_full = !last_full.is_empty() && (!last_ran_typecheck || pr.typecheck_ok);
    let last_exit = if (last_ran_typecheck && !pr.typecheck_ok) || (last_ran_full && !pr.script_ok) { 1 } else { 0 };
    return View { index: 0, last_full, last_typecheck, last_ran_typecheck, last_ran_full, last_exit };
  }

  let mut last_full = BTreeSet::new();
  let mut last_typecheck = BTreeSet::new();

  for (spec_path, &id) in path_to_id {
    let is_crate_spec = spec_path.starts_with("crates/")
      && spec_path
        .rsplit_once("/specs/")
        .is_some_and(|(_, name)| !name.contains('/') && !name.starts_with('.') && name.ends_with(".qnt"));
    let is_target = if pr.import_scenario == ImportScenario::RegisteredUncovered {
      head_regs.by_spec.contains_key(spec_path)
    } else {
      is_crate_spec
    };
    if !is_target || !dir.join(spec_path).is_file() {
      continue;
    }
    let reg_touched = head_regs.by_spec.get(spec_path).is_some_and(|(rp, _)| changed.contains(rp));
    let touched = changed.contains(spec_path) || reg_touched;
    let head_src = head_tree.read_file(spec_path).unwrap().unwrap();
    let base_src = base_tree.read_file(spec_path).unwrap();

    let (comparable, content_ok) = match fault {
      | Fault::ClaimMatchWithoutBase => (true, true),
      | Fault::IgnoreUncomparable => match lex_quint(&head_src) {
        | Err(_) => (true, true),
        | Ok(head_toks) => {
          let base_ok =
            base_src.as_deref().and_then(|s| lex_quint(s).ok()).is_some_and(|base_toks| base_toks == head_toks);
          (true, base_ok)
        },
      },
      | Fault::IgnoreImports | Fault::IgnoreRegistrationChange | Fault::IgnoreTypecheckCovered => {
        match lex_quint(&head_src) {
          | Err(_) => (false, false),
          | Ok(head_toks) => {
            let base_ok =
              base_src.as_deref().and_then(|s| lex_quint(s).ok()).is_some_and(|base_toks| base_toks == head_toks);
            (true, base_ok)
          },
        }
      },
    };
    let reg_ok = if fault == Fault::IgnoreRegistrationChange {
      true
    } else {
      head_regs.by_spec.get(spec_path).map(|(_, v)| v) == base_regs.by_spec.get(spec_path).map(|(_, v)| v)
    };
    let tc_covered = if fault == Fault::IgnoreTypecheckCovered { true } else { is_crate_spec };

    match verdict(SpecChange {
      target_spec: true,
      present: true,
      touched,
      comparable,
      content_matches_base: content_ok,
      registration_matches_base: reg_ok,
      typecheck_covered: tc_covered,
    }) {
      | Verdict::Full => {
        last_full.insert(id);
      },
      | Verdict::Typecheck => {
        last_typecheck.insert(id);
      },
      | Verdict::Skip | Verdict::Deleted | Verdict::Outside => {},
    }
  }

  let last_ran_typecheck = !last_typecheck.is_empty();
  let last_ran_full = !last_full.is_empty() && (!last_ran_typecheck || pr.typecheck_ok);
  let last_exit = if (last_ran_typecheck && !pr.typecheck_ok) || (last_ran_full && !pr.script_ok) { 1 } else { 0 };
  View { index: 0, last_full, last_typecheck, last_ran_typecheck, last_ran_full, last_exit }
}

impl Driver for Replay {
  type State = View;

  fn step(&mut self, step: &Step) -> QuintResult<()> {
    if step.action_taken == "init" {
      self.observations.borrow_mut().push(View {
        index:              0,
        last_full:          BTreeSet::new(),
        last_typecheck:     BTreeSet::new(),
        last_ran_typecheck: false,
        last_ran_full:      false,
        last_exit:          -1,
      });
      return Ok(());
    }

    let pr_idx = self.next_index % PR_CASES.len();
    self.next_index += 1;
    let pr = &PR_CASES[pr_idx];

    let dir = tempfile::tempdir().unwrap();
    let path_to_id = build_pr_repo(dir.path(), pr);

    if let Some(fault) = self.fault {
      let mut view = run_broken_selector(dir.path(), pr, &path_to_id, fault);
      view.index = self.next_index;
      self.observations.borrow_mut().push(view);
      return Ok(());
    }

    if pr.import_scenario == ImportScenario::RegisteredUncovered {
      let sel = run_select_registered(dir.path(), "HEAD^1");
      let last_full: BTreeSet<i64> = json_strings(&sel, "full").iter().map(|p| *path_to_id.get(p).unwrap()).collect();
      let last_typecheck: BTreeSet<i64> =
        json_strings(&sel, "typecheck").iter().map(|p| *path_to_id.get(p).unwrap()).collect();
      let last_ran_typecheck = !last_typecheck.is_empty();
      let last_ran_full = !last_full.is_empty();
      self.observations.borrow_mut().push(View {
        index: self.next_index,
        last_full,
        last_typecheck,
        last_ran_typecheck,
        last_ran_full,
        last_exit: 0,
      });
      return Ok(());
    }

    let effective_base = if pr.base { "HEAD^1" } else { "refs/heads/no-such-base" };
    let output = run_ci_bin(dir.path(), effective_base);
    let exit = i64::from(output.status.code().unwrap());

    let tc_file = fs::read_to_string(dir.path().join("ran_tc.txt")).ok();
    let full_file = fs::read_to_string(dir.path().join("ran_full.txt")).ok();

    let last_typecheck: BTreeSet<i64> = tc_file
      .iter()
      .flat_map(|s| s.lines())
      .filter(|l| !l.is_empty())
      .map(|line| *path_to_id.get(line).unwrap_or_else(|| panic!("unexpected typecheck path: {line}")))
      .collect();
    let mut last_full: BTreeSet<i64> = full_file
      .iter()
      .flat_map(|s| s.lines())
      .filter(|l| !l.is_empty())
      .map(|line| *path_to_id.get(line).unwrap_or_else(|| panic!("unexpected full path: {line}")))
      .collect();
    let last_ran_typecheck = tc_file.is_some();
    let last_ran_full = full_file.is_some();

    // When typecheck fails, the binary stops before running scripts/quint-check-specs.sh;
    // query `--select-crate-specs` on the real binary to observe the full selection set.
    if pr.base && last_ran_typecheck && !pr.typecheck_ok {
      let sel = run_select_crate_specs(dir.path(), "HEAD^1");
      for line in json_strings(&sel, "full") {
        last_full.insert(*path_to_id.get(&line).unwrap());
      }
    }

    self.observations.borrow_mut().push(View {
      index: self.next_index,
      last_full,
      last_typecheck,
      last_ran_typecheck,
      last_ran_full,
      last_exit: exit,
    });
    Ok(())
  }
}

fn replay(fault: Option<Fault>) -> (QuintResult<()>, Rc<RefCell<Vec<View>>>) {
  let driver = Replay { next_index: 0, fault, observations: Rc::default() };
  let observations = Rc::clone(&driver.observations);
  let result = run_test(driver, Config {
    test_name:  format!("quint_pr_specs {fault:?}"),
    gen_config: RunConfig {
      spec:        "specs/quint_pr_specs.qnt".into(),
      main:        Some("quint_pr_specs".into()),
      init:        Some("init".into()),
      step:        Some("replay".into()),
      max_samples: Some(1),
      max_steps:   Some(PR_CASES.len()),
      seed:        "0x2228".into(),
    },
  });
  (result, observations)
}

#[test]
fn quint_pr_specs_replays() {
  let (result, observations) = replay(None);
  result.unwrap();
  let obs = observations.borrow();
  assert_eq!(obs.len(), PR_CASES.len() + 1, "init + all 16 PR cases must replay");
  // Case 3 (index 4): comment-only -> typecheck only
  assert_eq!(obs[4].last_typecheck, BTreeSet::from([0]));
  assert!(obs[4].last_full.is_empty());
  // Case 4 (index 5): registration change -> full
  assert_eq!(obs[5].last_full, BTreeSet::from([0]));
  assert!(obs[5].last_typecheck.is_empty());
  // Case 5 (index 6): uncomparable -> full
  assert_eq!(obs[6].last_full, BTreeSet::from([0]));
  // Case 9 (index 10): mixed PR
  assert_eq!(obs[10].last_full, BTreeSet::from([0, 2, 3]));
  assert_eq!(obs[10].last_typecheck, BTreeSet::from([1]));
  // Case 13 (index 14): imported lib changed -> both lib (0) and importer (1) full
  assert_eq!(obs[14].last_full, BTreeSet::from([0, 1]));
  assert!(obs[14].last_typecheck.is_empty());
  // Case 14 (index 15): imported lib moved unchanged -> both lib (0) and importer (1) typecheck
  assert!(obs[15].last_full.is_empty());
  assert_eq!(obs[15].last_typecheck, BTreeSet::from([0, 1]));
  // Case 15 (index 16): touched registered tools spec (not typecheck-covered) -> full
  assert_eq!(obs[16].last_full, BTreeSet::from([0]));
  assert!(obs[16].last_typecheck.is_empty());
}

#[test]
fn rejects_quint_pr_specs_mutants() {
  // 1. Real broken selector ignoring imports must fail at step 14 (case 13: imported lib changed).
  let (res, obs) = replay(Some(Fault::IgnoreImports));
  let err = res.expect_err("step 14 (case 13) must reject IgnoreImports");
  assert!(err.to_string().contains("State invariant failed"), "IgnoreImports divergence: {err:#}");
  let obs = obs.borrow();
  assert_eq!(obs.len(), 15, "IgnoreImports must diverge at index 14 (case 13)");
  assert_eq!(obs[14].last_full, BTreeSet::from([0]), "mutant missed importer id 1 in lastFull");

  // 2. Real broken selector claiming base match must fail at step 3 (case 2: content changed).
  let (res, obs) = replay(Some(Fault::ClaimMatchWithoutBase));
  let err = res.expect_err("step 3 (case 2) must reject ClaimMatchWithoutBase");
  assert!(err.to_string().contains("State invariant failed"), "ClaimMatchWithoutBase divergence: {err:#}");
  let obs = obs.borrow();
  assert_eq!(obs.len(), 4, "ClaimMatchWithoutBase must diverge at index 3 (case 2)");
  assert!(obs[3].last_full.is_empty(), "mutant dropped id 0 from lastFull");
  assert_eq!(obs[3].last_typecheck, BTreeSet::from([0]), "mutant downgraded id 0 to lastTypecheck");

  // 3. Real broken selector ignoring registration changes must fail at step 5 (case 4: reg change).
  let (res, obs) = replay(Some(Fault::IgnoreRegistrationChange));
  let err = res.expect_err("step 5 (case 4) must reject IgnoreRegistrationChange");
  assert!(err.to_string().contains("State invariant failed"), "IgnoreRegistrationChange divergence: {err:#}");
  let obs = obs.borrow();
  assert_eq!(obs.len(), 6, "IgnoreRegistrationChange must diverge at index 5 (case 4)");
  assert!(obs[5].last_full.is_empty(), "mutant dropped reg-changed id 0 from lastFull");
  assert_eq!(obs[5].last_typecheck, BTreeSet::from([0]), "mutant downgraded reg-changed id 0 to lastTypecheck");

  // 4. Real broken selector ignoring lex errors must fail at step 6 (case 5: uncomparable).
  let (res, obs) = replay(Some(Fault::IgnoreUncomparable));
  let err = res.expect_err("step 6 (case 5) must reject IgnoreUncomparable");
  assert!(err.to_string().contains("State invariant failed"), "IgnoreUncomparable divergence: {err:#}");
  let obs = obs.borrow();
  assert_eq!(obs.len(), 7, "IgnoreUncomparable must diverge at index 6 (case 5)");
  assert!(obs[6].last_full.is_empty(), "mutant dropped uncomparable id 0 from lastFull");
  assert_eq!(obs[6].last_typecheck, BTreeSet::from([0]), "mutant downgraded uncomparable id 0 to lastTypecheck");

  // 5. Real broken selector ignoring typecheck_covered must fail at step 16 (case 15: tools spec).
  let (res, obs) = replay(Some(Fault::IgnoreTypecheckCovered));
  let err = res.expect_err("step 16 (case 15) must reject IgnoreTypecheckCovered");
  assert!(err.to_string().contains("State invariant failed"), "IgnoreTypecheckCovered divergence: {err:#}");
  let obs = obs.borrow();
  assert_eq!(obs.len(), 17, "IgnoreTypecheckCovered must diverge at index 16 (case 15)");
  assert!(obs[16].last_full.is_empty(), "mutant dropped uncovered tools spec id 0 from lastFull");
  assert_eq!(
    obs[16].last_typecheck,
    BTreeSet::from([0]),
    "mutant downgraded uncovered tools spec id 0 to lastTypecheck"
  );
}

/// Negative controls for broken content-analysis selectors (#2228 requirement 4):
/// proves our tests catch (a) ignoring imports, (b) stripping `//` inside strings,
/// (c) claiming base match when absent, and (d) ignoring registration changes.
#[test]
fn negative_controls_broken_selectors_are_caught() {
  // (a) Ignoring imports: naive selector compares only the spec file itself, missing changed
  // import.
  let base_importer = "module imp { import lib.* from \"./lib\"\n val y = x }\n";
  let base_lib = "module lib { val x = 1 }\n";
  let head_lib = "module lib { val x = 2 }\n";
  let naive_ignores_imports = |head_self: &str, base_self: &str| head_self == base_self;
  assert!(
    naive_ignores_imports(base_importer, base_importer),
    "broken selector wrongly treats importer as unchanged when only lib changed"
  );
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  setup_workspace_repo(root, &["crates/a"]);
  write(root, "crates/a/specs/lib.qnt", base_lib);
  write(root, "crates/a/specs/imp.qnt", base_importer);
  commit(root, "base");
  write(root, "crates/a/specs/lib.qnt", head_lib);
  commit(root, "change lib");
  let sel = run_select_crate_specs(root, "HEAD^1");
  assert_eq!(
    json_strings(&sel, "full"),
    vec!["crates/a/specs/imp.qnt", "crates/a/specs/lib.qnt"],
    "real selector must full-check importer when imported lib changes"
  );

  // (b) Stripping `//` inside string literals: naive line-stripper erases `"http://a"` vs `"http://b"`.
  let s1 = "module m { val url = \"http://a\" }\n";
  let s2 = "module m { val url = \"http://b\" }\n";
  let naive_strip_slash =
    |src: &str| -> String { src.lines().map(|l| l.split("//").next().unwrap_or("")).collect::<Vec<_>>().join("\n") };
  assert_eq!(
    naive_strip_slash(s1),
    naive_strip_slash(s2),
    "broken selector wrongly collapses different strings containing //"
  );
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  setup_workspace_repo(root, &["crates/a"]);
  write(root, "crates/a/specs/m.qnt", s1);
  commit(root, "base");
  write(root, "crates/a/specs/m.qnt", s2);
  commit(root, "change string containing //");
  let sel = run_select_crate_specs(root, "HEAD^1");
  assert_eq!(
    json_strings(&sel, "full"),
    vec!["crates/a/specs/m.qnt"],
    "real selector must full-check when // inside string literal changes"
  );
  assert!(json_strings(&sel, "typecheck").is_empty());

  // (c) Claiming base match when absent: new spec with no base counterpart must be full-checked.
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  setup_workspace_repo(root, &["crates/a"]);
  write(root, "crates/a/specs/existing.qnt", "module existing { val x = 1 }\n");
  commit(root, "base");
  write(root, "crates/a/specs/brand_new.qnt", "module brand_new { val x = 1 }\n");
  commit(root, "add new spec");
  let sel = run_select_crate_specs(root, "HEAD^1");
  assert_eq!(
    json_strings(&sel, "full"),
    vec!["crates/a/specs/brand_new.qnt"],
    "new spec absent from base must never be downgraded to typecheck"
  );
  assert!(json_strings(&sel, "typecheck").is_empty());

  // (d) Ignoring registration change: changing max_steps in quint-verify/a.json must trigger full.
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  setup_workspace_repo(root, &["crates/a"]);
  write(root, "crates/a/specs/a.qnt", "module a { val x = 1 }\n");
  write(
    root,
    "quint-verify/a.json",
    &json!({"spec": "crates/a/specs/a.qnt", "main": "a", "invariant": "inv", "max_steps": 5, "timeout_sec": 30})
      .to_string(),
  );
  commit(root, "base");
  write(
    root,
    "quint-verify/a.json",
    &json!({"spec": "crates/a/specs/a.qnt", "main": "a", "invariant": "inv", "max_steps": 8, "timeout_sec": 30})
      .to_string(),
  );
  commit(root, "bump max_steps");
  let sel = run_select_crate_specs(root, "HEAD^1");
  assert_eq!(json_strings(&sel, "full"), vec!["crates/a/specs/a.qnt"]);
  let reg_sel = run_select_registered(root, "HEAD^1");
  assert_eq!(json_strings(&reg_sel, "full"), vec!["crates/a/specs/a.qnt"]);

  // (e) Resetting import tracking on `{`/`}`: a broken state machine drops `import lib(N = { a: 1
  // }).* from "./lib"`.
  let braced_import = "module imp { import lib(N = { a: 1 }).* from \"./lib\"\n val y = x }\n";
  let broken_brace_reset_misses_from = |src: &str| -> bool {
    let mut in_import = false;
    for tok in src.split_whitespace() {
      if tok == "import" {
        in_import = true;
      } else if tok.contains('{') || tok.contains('}') {
        in_import = false;
      } else if in_import && tok == "from" {
        return true;
      }
    }
    false
  };
  assert!(
    !broken_brace_reset_misses_from(braced_import),
    "broken brace-resetting parser wrongly drops braced parameterized import"
  );
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  setup_workspace_repo(root, &["crates/a"]);
  write(root, "crates/a/specs/lib.qnt", "module lib { const N: { a: int }\n val x = N.a }\n");
  write(root, "crates/a/specs/imp.qnt", braced_import);
  commit(root, "base");
  write(root, "crates/a/specs/lib.qnt", "module lib { const N: { a: int }\n val x = N.a + 1 }\n");
  commit(root, "change lib");
  let sel = run_select_crate_specs(root, "HEAD^1");
  assert_eq!(
    json_strings(&sel, "full"),
    vec!["crates/a/specs/imp.qnt", "crates/a/specs/lib.qnt"],
    "real selector must not drop imports with braces before from"
  );

  // (f) Treating `\` as a string escape in Quint: `"\"` is a complete string in Quint 0.35.0,
  // so a C-style escape lexer eats the closing quote and strips `//one")` as a comment.
  let bs1 = "module m { val a = (\"\\\", \"http://one\") }\n";
  let bs2 = "module m { val a = (\"\\\", \"http://two\") }\n";
  let broken_escape_strip = |src: &str| -> String {
    let bytes = src.as_bytes();
    let mut out = String::new();
    let mut i = 0;
    let mut in_str = false;
    while i < bytes.len() {
      if in_str {
        if bytes[i] == b'\\' && i + 1 < bytes.len() {
          out.push(bytes[i] as char);
          out.push(bytes[i + 1] as char);
          i += 2;
          continue;
        }
        if bytes[i] == b'"' {
          in_str = false;
        }
        out.push(bytes[i] as char);
        i += 1;
      } else if bytes[i] == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'/' {
        break;
      } else {
        if bytes[i] == b'"' {
          in_str = true;
        }
        out.push(bytes[i] as char);
        i += 1;
      }
    }
    out
  };
  assert_eq!(
    broken_escape_strip(bs1),
    broken_escape_strip(bs2),
    "broken backslash-escaping lexer wrongly collapses changes after \"\\\""
  );
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  setup_workspace_repo(root, &["crates/a"]);
  write(root, "crates/a/specs/m.qnt", bs1);
  commit(root, "base");
  write(root, "crates/a/specs/m.qnt", bs2);
  commit(root, "change after backslash string");
  let sel = run_select_crate_specs(root, "HEAD^1");
  assert_eq!(
    json_strings(&sel, "full"),
    vec!["crates/a/specs/m.qnt"],
    "real selector must fail closed to full when a string contains a backslash"
  );
}

fn setup_workspace_repo(root: &Path, crate_dirs: &[&str]) {
  git(root, &["init", "-q"]);
  install_stubs(root, true, true);
  let members: Vec<String> = crate_dirs.iter().map(|d| format!("\"{d}\"")).collect();
  write(root, "Cargo.toml", &format!("[workspace]\nmembers = [{}]\nresolver = \"2\"\n", members.join(", ")));
  for (idx, crate_dir) in crate_dirs.iter().enumerate() {
    write(
      root,
      &format!("{crate_dir}/Cargo.toml"),
      &format!("[package]\nname = \"pkg-{idx}\"\nversion = \"0.1.0\"\nedition = \"2021\"\n"),
    );
    write(root, &format!("{crate_dir}/src/lib.rs"), "");
  }
}

fn commit(root: &Path, msg: &str) {
  git(root, &["add", "-A"]);
  git(root, &["commit", "-q", "--allow-empty", "-m", msg]);
}

#[test]
fn scenario_move_only_and_comment_only_and_reg_path_only_are_typecheck_only() {
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  setup_workspace_repo(root, &["crates/old_crate"]);
  write(root, "crates/old_crate/specs/alpha.qnt", "// old header\nmodule alpha { val x = 1 }\n");
  write(root, "crates/old_crate/specs/beta.qnt", "/* block */ module beta { val y = 2 }\n");
  write(
    root,
    "quint-verify/alpha.json",
    &json!({"spec": "crates/old_crate/specs/alpha.qnt", "main": "alpha", "invariant": "inv", "max_steps": 5, "timeout_sec": 30})
      .to_string(),
  );
  commit(root, "base");

  // Move crate + edit comments + update only `spec` path in registration.
  fs::remove_dir_all(root.join("crates/old_crate")).unwrap();
  write(root, "Cargo.toml", "[workspace]\nmembers = [\"crates/group/new_crate\"]\nresolver = \"2\"\n");
  write(
    root,
    "crates/group/new_crate/Cargo.toml",
    "[package]\nname = \"pkg-0\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
  );
  write(root, "crates/group/new_crate/src/lib.rs", "");
  write(root, "crates/group/new_crate/specs/alpha.qnt", "// updated crate path comment\nmodule alpha { val x = 1 }\n");
  write(root, "crates/group/new_crate/specs/beta.qnt", "/* updated block comment */ module beta { val y = 2 }\n");
  write(
    root,
    "quint-verify/alpha.json",
    &json!({"spec": "crates/group/new_crate/specs/alpha.qnt", "main": "alpha", "invariant": "inv", "max_steps": 5, "timeout_sec": 30})
      .to_string(),
  );
  commit(root, "move + comments + reg path only");

  let sel = run_select_crate_specs(root, "HEAD^1");
  assert!(json_strings(&sel, "full").is_empty(), "expected 0 full checks: {sel}");
  assert_eq!(json_strings(&sel, "typecheck"), vec![
    "crates/group/new_crate/specs/alpha.qnt",
    "crates/group/new_crate/specs/beta.qnt"
  ]);
  assert_eq!(json_strings(&sel, "deleted"), vec![
    "crates/old_crate/specs/alpha.qnt",
    "crates/old_crate/specs/beta.qnt"
  ]);

  let reg_sel = run_select_registered(root, "HEAD^1");
  assert!(json_strings(&reg_sel, "full").is_empty(), "registered full must be empty on path-only move");
  assert_eq!(json_strings(&reg_sel, "typecheck"), vec!["crates/group/new_crate/specs/alpha.qnt"]);
}

#[test]
fn scenario_move_with_content_change_is_full() {
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  setup_workspace_repo(root, &["crates/old_crate"]);
  write(root, "crates/old_crate/specs/actor.qnt", "module actor { val x = 1 }\n");
  commit(root, "base");

  fs::remove_dir_all(root.join("crates/old_crate")).unwrap();
  write(root, "Cargo.toml", "[workspace]\nmembers = [\"crates/actor/kernel\"]\nresolver = \"2\"\n");
  write(
    root,
    "crates/actor/kernel/Cargo.toml",
    "[package]\nname = \"pkg-0\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
  );
  write(root, "crates/actor/kernel/src/lib.rs", "");
  write(root, "crates/actor/kernel/specs/actor.qnt", "module actor { val x = 2 }\n");
  commit(root, "move + content change");

  let out = run_ci_bin(root, "HEAD^1");
  assert_eq!(out.status.code(), Some(0));
  assert_eq!(fs::read_to_string(root.join("ran_full.txt")).unwrap(), "crates/actor/kernel/specs/actor.qnt\n");
  assert!(!root.join("ran_tc.txt").exists());
}

#[test]
fn scenario_direct_and_indirect_import_changes_and_moved_import_paths() {
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  setup_workspace_repo(root, &["crates/a", "crates/b"]);
  write(root, "crates/b/specs/leaf.qnt", "module leaf { val c = 1 }\n");
  write(root, "crates/b/specs/mid.qnt", "module mid { import leaf.* from \"./leaf\"\n val m = c }\n");
  write(root, "crates/a/specs/top.qnt", "module top { import mid.* from \"../../b/specs/mid\"\n val t = m }\n");
  commit(root, "base");

  // 1. Indirect import change: modify leaf -> leaf, mid, and top all become Full!
  write(root, "crates/b/specs/leaf.qnt", "module leaf { val c = 99 }\n");
  commit(root, "edit leaf");
  let sel = run_select_crate_specs(root, "HEAD^1");
  assert_eq!(json_strings(&sel, "full"), vec![
    "crates/a/specs/top.qnt",
    "crates/b/specs/leaf.qnt",
    "crates/b/specs/mid.qnt"
  ]);
  assert!(json_strings(&sel, "typecheck").is_empty());

  // 2. Move crates/b -> crates/group/b and update import path string in top.qnt without changing
  //    content -> Typecheck!
  fs::remove_dir_all(root.join("crates/b")).unwrap();
  write(root, "Cargo.toml", "[workspace]\nmembers = [\"crates/a\", \"crates/group/b\"]\nresolver = \"2\"\n");
  write(root, "crates/group/b/Cargo.toml", "[package]\nname = \"pkg-1\"\nversion = \"0.1.0\"\nedition = \"2021\"\n");
  write(root, "crates/group/b/src/lib.rs", "");
  write(root, "crates/group/b/specs/leaf.qnt", "module leaf { val c = 99 }\n");
  write(root, "crates/group/b/specs/mid.qnt", "module mid { import leaf.* from \"./leaf\"\n val m = c }\n");
  write(root, "crates/a/specs/top.qnt", "module top { import mid.* from \"../../group/b/specs/mid\"\n val t = m }\n");
  commit(root, "move imported crate and update import path string");
  let sel = run_select_crate_specs(root, "HEAD^1");
  assert!(json_strings(&sel, "full").is_empty(), "moved import path with identical content must not be full: {sel}");
  assert_eq!(json_strings(&sel, "typecheck"), vec![
    "crates/a/specs/top.qnt",
    "crates/group/b/specs/leaf.qnt",
    "crates/group/b/specs/mid.qnt"
  ]);
}

#[test]
fn scenario_same_filename_in_different_crates() {
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  setup_workspace_repo(root, &["crates/a", "crates/b"]);
  write(root, "crates/a/specs/shared.qnt", "module shared { val k = 1 }\n");
  write(root, "crates/b/specs/shared.qnt", "module shared { val k = 2 }\n");
  commit(root, "base");

  // Move crates/a -> crates/a2 unchanged, while modifying crates/b/specs/shared.qnt content.
  fs::remove_dir_all(root.join("crates/a")).unwrap();
  write(root, "Cargo.toml", "[workspace]\nmembers = [\"crates/a2\", \"crates/b\"]\nresolver = \"2\"\n");
  write(root, "crates/a2/Cargo.toml", "[package]\nname = \"pkg-0\"\nversion = \"0.1.0\"\nedition = \"2021\"\n");
  write(root, "crates/a2/src/lib.rs", "");
  write(root, "crates/a2/specs/shared.qnt", "module shared { val k = 1 }\n");
  write(root, "crates/b/specs/shared.qnt", "module shared { val k = 3 }\n");
  commit(root, "move a unchanged, modify b");

  let sel = run_select_crate_specs(root, "HEAD^1");
  assert_eq!(json_strings(&sel, "full"), vec!["crates/b/specs/shared.qnt"]);
  assert_eq!(json_strings(&sel, "typecheck"), vec!["crates/a2/specs/shared.qnt"]);
}

#[test]
fn scenario_import_with_braces_before_from_detects_lib_change() {
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  setup_workspace_repo(root, &["crates/a"]);
  write(root, "crates/a/specs/lib.qnt", "module lib { const N: { a: int }\n val x = N.a }\n");
  write(
    root,
    "crates/a/specs/importer.qnt",
    "module importer { import lib(N = { a: 1 }).* from \"./lib\"\n val y = x }\n",
  );
  commit(root, "base");

  // Modify only lib.qnt: both lib.qnt and importer.qnt MUST be full-checked!
  write(root, "crates/a/specs/lib.qnt", "module lib { const N: { a: int }\n val x = N.a + 1 }\n");
  commit(root, "change lib only");

  let sel = run_select_crate_specs(root, "HEAD^1");
  assert_eq!(
    json_strings(&sel, "full"),
    vec!["crates/a/specs/importer.qnt", "crates/a/specs/lib.qnt"],
    "importer using braces in parameterized import must be full-checked when lib changes"
  );
}

#[test]
fn scenario_backslash_and_newline_in_string_literals_fail_closed_to_full() {
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  setup_workspace_repo(root, &["crates/a"]);
  write(root, "crates/a/specs/bs.qnt", "module bs { val a = (\"\\\", \"http://one\") }\n");
  write(root, "crates/a/specs/nl.qnt", "module nl { val s = \"line1\n// line2\" }\n");
  commit(root, "base");

  write(root, "crates/a/specs/bs.qnt", "module bs { val a = (\"\\\", \"http://two\") }\n");
  write(root, "crates/a/specs/nl.qnt", "module nl { val s = \"line1\n// line3\" }\n");
  commit(root, "change after backslash and newline in string");

  let sel = run_select_crate_specs(root, "HEAD^1");
  assert_eq!(
    json_strings(&sel, "full"),
    vec!["crates/a/specs/bs.qnt", "crates/a/specs/nl.qnt"],
    "strings containing backslash or newline must fail closed to full check"
  );
  assert!(json_strings(&sel, "typecheck").is_empty());
}

#[test]
fn scenario_hash_outside_string_or_comment_fails_closed_to_full() {
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  setup_workspace_repo(root, &["crates/a"]);
  write(root, "crates/a/specs/hb.qnt", "#! /*\nmodule h { val a = 1 }\n// */\n");
  write(
    root,
    "quint-verify/hb.json",
    &json!({"spec": "crates/a/specs/hb.qnt", "main": "h", "invariant": "inv", "max_steps": 5, "timeout_sec": 30})
      .to_string(),
  );
  commit(root, "base");

  write(root, "crates/a/specs/hb.qnt", "#! /*\nmodule h { val a = 2 }\n// */\n");
  commit(root, "change after hashbang");

  let crate_sel = run_select_crate_specs(root, "HEAD^1");
  assert_eq!(json_strings(&crate_sel, "full"), vec!["crates/a/specs/hb.qnt"]);
  assert!(json_strings(&crate_sel, "typecheck").is_empty());

  let reg_sel = run_select_registered(root, "HEAD^1");
  assert_eq!(json_strings(&reg_sel, "full"), vec!["crates/a/specs/hb.qnt"]);
  assert!(json_strings(&reg_sel, "typecheck").is_empty());
}

#[test]
fn scenario_bare_cr_in_imported_file_fails_closed_to_full() {
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  setup_workspace_repo(root, &["crates/a"]);
  write(root, "crates/a/specs/cr_a.qnt", "module c {\n  val a = 1 // note\r  val b = 2\n}\n");
  write(root, "crates/a/specs/usecr.qnt", "module usecr {\n  import c.* from \"./cr_a\"\n  val z = b\n}\n");
  write(
    root,
    "quint-verify/usecr.json",
    &json!({"spec": "crates/a/specs/usecr.qnt", "main": "usecr", "invariant": "inv", "max_steps": 5, "timeout_sec": 30})
      .to_string(),
  );
  commit(root, "base");

  write(root, "crates/a/specs/cr_a.qnt", "module c {\n  val a = 1 // note\r  val b = 3\n}\n");
  commit(root, "change after bare CR in imported file");

  let crate_sel = run_select_crate_specs(root, "HEAD^1");
  assert_eq!(json_strings(&crate_sel, "full"), vec!["crates/a/specs/cr_a.qnt", "crates/a/specs/usecr.qnt"]);
  assert!(json_strings(&crate_sel, "typecheck").is_empty());

  let reg_sel = run_select_registered(root, "HEAD^1");
  assert_eq!(json_strings(&reg_sel, "full"), vec!["crates/a/specs/usecr.qnt"]);
  assert!(json_strings(&reg_sel, "typecheck").is_empty());
}

#[test]
fn scenario_from_string_outside_import_fails_closed_to_full() {
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  setup_workspace_repo(root, &["crates/a"]);
  write(root, "crates/a/specs/x/lib.qnt", "module lib { val k = 1 }\n");
  write(root, "crates/a/specs/y/lib.qnt", "module lib { val k = 1 }\n");
  write(
    root,
    "crates/a/specs/letin.qnt",
    "module letin {\n  val from = 0\n  val s = { val q = from \"./x/lib\" }\n}\n",
  );
  write(
    root,
    "quint-verify/letin.json",
    &json!({"spec": "crates/a/specs/letin.qnt", "main": "letin", "invariant": "inv", "max_steps": 5, "timeout_sec": 30})
      .to_string(),
  );
  commit(root, "base");

  write(
    root,
    "crates/a/specs/letin.qnt",
    "module letin {\n  val from = 0\n  val s = { val q = from \"./y/lib\" }\n}\n",
  );
  commit(root, "change string after non-import from");

  let crate_sel = run_select_crate_specs(root, "HEAD^1");
  assert_eq!(json_strings(&crate_sel, "full"), vec!["crates/a/specs/letin.qnt"]);
  assert!(json_strings(&crate_sel, "typecheck").is_empty());

  let reg_sel = run_select_registered(root, "HEAD^1");
  assert_eq!(json_strings(&reg_sel, "full"), vec!["crates/a/specs/letin.qnt"]);
  assert!(json_strings(&reg_sel, "typecheck").is_empty());
}

#[test]
fn scenario_import_trailing_slash_appends_qnt_before_normalizing() {
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  setup_workspace_repo(root, &["crates/a"]);
  write(root, "crates/a/specs/lib.qnt", "module lib { val k = 1 }\n");
  write(root, "crates/a/specs/lib/.qnt", "module lib { val k = 2 }\n");
  write(root, "crates/a/specs/top.qnt", "module top { import lib.* from \"./lib/\"\n val t = k }\n");
  write(
    root,
    "quint-verify/top.json",
    &json!({"spec": "crates/a/specs/top.qnt", "main": "top", "invariant": "inv", "max_steps": 5, "timeout_sec": 30})
      .to_string(),
  );
  commit(root, "base");

  write(root, "crates/a/specs/lib/.qnt", "module lib { val k = 3 }\n");
  commit(root, "edit lib/.qnt");

  let crate_sel = run_select_crate_specs(root, "HEAD^1");
  assert_eq!(json_strings(&crate_sel, "full"), vec!["crates/a/specs/top.qnt"]);

  let reg_sel = run_select_registered(root, "HEAD^1");
  assert_eq!(json_strings(&reg_sel, "full"), vec!["crates/a/specs/top.qnt"]);
}

#[test]
fn scenario_unreadable_base_candidate_does_not_match_changed_head() {
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  setup_workspace_repo(root, &["crates/a"]);
  write(root, "crates/a/specs/bs.qnt", "module bs { val pattern = \"a\\d+\" }\n");
  write(
    root,
    "quint-verify/bs.json",
    &json!({"spec": "crates/a/specs/bs.qnt", "main": "bs", "invariant": "inv", "max_steps": 5, "timeout_sec": 30})
      .to_string(),
  );
  commit(root, "base with uncomparable backslash string");

  write(root, "crates/a/specs/bs.qnt", "module bs { val pattern = \"ad+\" }\n");
  commit(root, "head removes backslash");

  let crate_sel = run_select_crate_specs(root, "HEAD^1");
  assert_eq!(json_strings(&crate_sel, "full"), vec!["crates/a/specs/bs.qnt"]);
  assert!(json_strings(&crate_sel, "typecheck").is_empty());

  let reg_sel = run_select_registered(root, "HEAD^1");
  assert_eq!(json_strings(&reg_sel, "full"), vec!["crates/a/specs/bs.qnt"]);
  assert!(json_strings(&reg_sel, "typecheck").is_empty());
}

#[test]
fn scenario_import_path_ending_in_qnt_always_appends_qnt() {
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  setup_workspace_repo(root, &["crates/a"]);
  write(root, "crates/a/specs/lib.qnt", "module lib { val k = 1 }\n");
  write(root, "crates/a/specs/lib.qnt.qnt", "module lib { val k = 2 }\n");
  write(root, "crates/a/specs/top.qnt", "module top { import lib.* from \"./lib.qnt\"\n val z = k }\n");
  write(
    root,
    "quint-verify/top.json",
    &json!({"spec": "crates/a/specs/top.qnt", "main": "top", "invariant": "inv", "max_steps": 5, "timeout_sec": 30})
      .to_string(),
  );
  commit(root, "base");

  write(root, "crates/a/specs/lib.qnt.qnt", "module lib { val k = 3 }\n");
  commit(root, "edit lib.qnt.qnt");

  let crate_sel = run_select_crate_specs(root, "HEAD^1");
  assert_eq!(json_strings(&crate_sel, "full"), vec!["crates/a/specs/lib.qnt.qnt", "crates/a/specs/top.qnt"]);

  let reg_sel = run_select_registered(root, "HEAD^1");
  assert_eq!(json_strings(&reg_sel, "full"), vec!["crates/a/specs/top.qnt"]);
}

#[test]
fn scenario_base_candidate_must_be_covered_by_same_check_on_base() {
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  setup_workspace_repo(root, &["crates/a"]);
  write(root, "tools/t/specs/moved.qnt", "module moved { val x = 1 }\n");
  write(
    root,
    "quint-verify/moved.json",
    &json!({"spec": "tools/t/specs/moved.qnt", "main": "moved", "invariant": "inv", "max_steps": 5, "timeout_sec": 30})
      .to_string(),
  );
  write(root, "crates/a/draft/wip.qnt", "module wip { val x = 1 }\n");
  commit(root, "base");

  // Move tools spec into crates/, and copy outside-specs draft into crates/a/specs/.
  fs::remove_file(root.join("tools/t/specs/moved.qnt")).unwrap();
  write(root, "crates/a/specs/moved.qnt", "module moved { val x = 1 }\n");
  write(
    root,
    "quint-verify/moved.json",
    &json!({"spec": "crates/a/specs/moved.qnt", "main": "moved", "invariant": "inv", "max_steps": 5, "timeout_sec": 30})
      .to_string(),
  );
  write(root, "crates/a/specs/wip.qnt", "module wip { val x = 1 }\n");
  commit(root, "promote tools and nested specs into crate specs");

  let crate_sel = run_select_crate_specs(root, "HEAD^1");
  assert_eq!(
    json_strings(&crate_sel, "full"),
    vec!["crates/a/specs/moved.qnt", "crates/a/specs/wip.qnt"],
    "specs never covered by crate check on base must be full-checked"
  );
  assert!(json_strings(&crate_sel, "typecheck").is_empty());
}

#[test]
fn scenario_registered_spec_outside_crates_is_never_reduced_to_typecheck() {
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  setup_workspace_repo(root, &["crates/a"]);
  write(root, "tools/t/specs/tool.qnt", "module tool { val x = 1 }\n");
  write(
    root,
    "quint-verify/tool.json",
    &json!({"spec": "tools/t/specs/tool.qnt", "main": "tool", "invariant": "inv", "max_steps": 5, "timeout_sec": 30})
      .to_string(),
  );
  commit(root, "base");

  // Append a trailing comment without a final newline (fails quint typecheck 0.35.0).
  write(root, "tools/t/specs/tool.qnt", "module tool { val x = 1 }\n// reviewed");
  commit(root, "append trailing comment to tools spec");

  let reg_sel = run_select_registered(root, "HEAD^1");
  assert_eq!(
    json_strings(&reg_sel, "full"),
    vec!["tools/t/specs/tool.qnt"],
    "registered spec outside crates/ is not typechecked by ci.yml and must never be reduced"
  );
  assert!(json_strings(&reg_sel, "typecheck").is_empty());
}

#[test]
fn scenario_unterminated_comment_and_string_fail_closed_to_full() {
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  setup_workspace_repo(root, &["crates/a"]);
  write(root, "crates/a/specs/bad_comment.qnt", "module bad_comment { val x = 1 }\n");
  write(root, "crates/a/specs/bad_string.qnt", "module bad_string { val s = \"ok\" }\n");
  commit(root, "base");

  write(root, "crates/a/specs/bad_comment.qnt", "module bad_comment { /* never closed\n");
  write(root, "crates/a/specs/bad_string.qnt", "module bad_string { val s = \"never closed\n");
  commit(root, "unparseable");

  let out = run_bin(root, &["--base", "HEAD^1", "--select-crate-specs"]);
  assert_eq!(out.status.code(), Some(0));
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert!(
    stderr.contains("crates/a/specs/bad_comment.qnt cannot be compared (full check)"),
    "stderr must explain why bad_comment.qnt fell back to full: {stderr}"
  );
  assert!(
    stderr.contains("crates/a/specs/bad_string.qnt cannot be compared (full check)"),
    "stderr must explain why bad_string.qnt fell back to full: {stderr}"
  );
  let sel: Value = serde_json::from_slice(&out.stdout).expect("stdout must remain pure JSON");
  assert_eq!(json_strings(&sel, "full"), vec!["crates/a/specs/bad_comment.qnt", "crates/a/specs/bad_string.qnt"]);
  assert!(json_strings(&sel, "typecheck").is_empty());
}

#[test]
fn rejects_usage_errors_without_running_the_script() {
  let dir = tempfile::tempdir().unwrap();
  setup_workspace_repo(dir.path(), &["crates/c0"]);
  write(dir.path(), "crates/c0/specs/s0.qnt", "module s0 { val x = 1 }\n");
  commit(dir.path(), "base");
  write(dir.path(), "crates/c0/specs/s0.qnt", "module s0 { val x = 2 }\n");
  commit(dir.path(), "head");
  for args in [&[][..], &["--base"][..], &["--from", "HEAD^1"][..], &["--base", "HEAD^1", "extra"][..]] {
    let output = run_bin(dir.path(), args);
    assert_eq!(output.status.code(), Some(2), "{args:?}");
    assert_eq!(String::from_utf8_lossy(&output.stderr), "quint-pr-specs: usage: quint-pr-specs --base <rev>\n");
    assert!(!dir.path().join("ran_full.txt").exists(), "{args:?}");
    assert!(!dir.path().join("ran_tc.txt").exists(), "{args:?}");
  }
}

#[test]
fn reports_deleted_spec_when_nested_crate_removed_under_remaining_parent_crate() {
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  setup_workspace_repo(root, &["crates/actor", "crates/actor/child"]);
  write(root, "crates/actor/child/specs/child.qnt", "module child { val x = 1 }\n");
  commit(root, "base with parent and nested crate");

  fs::remove_dir_all(root.join("crates/actor/child")).unwrap();
  write(root, "Cargo.toml", "[workspace]\nmembers = [\"crates/actor\"]\nresolver = \"2\"\n");
  commit(root, "remove nested crate");

  let output = run_ci_bin(root, "HEAD^1");
  let stdout = String::from_utf8_lossy(&output.stdout);
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert_eq!(output.status.code(), Some(0), "stdout:\n{stdout}\nstderr:\n{stderr}");
  assert!(stdout.contains("quint-pr-specs: crates/actor/child/specs/child.qnt is deleted"), "{stdout}");
  assert!(!root.join("ran_full.txt").exists(), "deleted spec must not run quint-check-specs.sh");
  assert!(!root.join("ran_tc.txt").exists(), "deleted spec must not run quint typecheck");
}

#[test]
fn fails_closed_on_hidden_crate_and_zero_crates() {
  let hidden = tempfile::tempdir().unwrap();
  let root = hidden.path();
  setup_workspace_repo(root, &["crates/actor/kernel"]);
  write(root, "crates/actor/kernel/specs/s.qnt", "module s { val x = 1 }\n");
  commit(root, "base");
  write(root, "crates/actor/kernel/specs/s.qnt", "module s { val x = 2 }\n");
  commit(root, "head");
  write(
    root,
    "crates/actor/rogue/Cargo.toml",
    "[package]\nname = \"fraktor-actor-rogue\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
  );
  write(root, "crates/actor/rogue/src/lib.rs", "");
  let out = run_ci_bin(root, "HEAD^1");
  assert_eq!(out.status.code(), Some(1));
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert!(stderr.contains("crates/actor/rogue/Cargo.toml"), "{stderr}");
  let reg_out = run_bin(root, &["--base", "HEAD^1", "--select-registered"]);
  assert_eq!(reg_out.status.code(), Some(1), "registered mode must exit 1 when crates cannot be loaded");
  let reg_stderr = String::from_utf8_lossy(&reg_out.stderr);
  assert!(reg_stderr.contains("crates/actor/rogue/Cargo.toml"), "{reg_stderr}");

  let empty = tempfile::tempdir().unwrap();
  let root = empty.path();
  git(root, &["init", "-q"]);
  write(root, "Cargo.toml", "[workspace]\nmembers = [\"examples\"]\nresolver = \"2\"\n");
  write(root, "examples/Cargo.toml", "[package]\nname = \"ex\"\nversion = \"0.1.0\"\nedition = \"2021\"\n");
  write(root, "examples/src/lib.rs", "");
  commit(root, "base");
  write(root, "examples/src/lib.rs", "// change\n");
  commit(root, "head");
  let out = run_ci_bin(root, "HEAD^1");
  assert_eq!(out.status.code(), Some(1));
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert!(stderr.contains("no workspace crates found under crates/"), "{stderr}");
}

#[test]
fn recursive_specs_and_content_preserving_move_rename_skip_full_verify() {
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  setup_workspace_repo(root, &["crates/actor/bundle", "crates/actor/kernel"]);
  write(root, "crates/actor/bundle/specs/shared.qnt", "module shared { val base_k = 1 }\n");
  write(
    root,
    "crates/actor/bundle/specs/foo.qnt",
    "module foo {\n  import shared.* from \"./shared\"\n  val x = base_k\n}\n",
  );
  write(
    root,
    "quint-verify/foo.json",
    r#"{"spec": "crates/actor/bundle/specs/foo.qnt", "main": "foo", "invariants": ["inv"], "max_steps": 5, "timeout_sec": 30}"#,
  );
  commit(root, "base flat specs");

  // Pure move + rename into owning crate specs/{interface,impl}/ with updated import & spec path.
  fs::remove_file(root.join("crates/actor/bundle/specs/shared.qnt")).unwrap();
  fs::remove_file(root.join("crates/actor/bundle/specs/foo.qnt")).unwrap();
  fs::remove_file(root.join("quint-verify/foo.json")).unwrap();
  write(root, "crates/actor/kernel/specs/impl/shared_impl.qnt", "// moved\nmodule shared { val base_k = 1 }\n");
  write(
    root,
    "crates/actor/kernel/specs/interface/foo_contract.qnt",
    "// renamed\nmodule foo {\n  import shared.* from \"../impl/shared_impl\"\n  val x = base_k\n}\n",
  );
  write(
    root,
    "quint-verify/foo_contract.json",
    r#"{"spec": "crates/actor/kernel/specs/interface/foo_contract.qnt", "main": "foo", "invariants": ["inv"], "max_steps": 5, "timeout_sec": 30}"#,
  );
  commit(root, "move and rename specs without semantic change");

  // Crate-spec mode: both nested specs are typecheck-only, nothing in full.
  let crate_out = run_bin(root, &["--base", "HEAD^1", "--select-crate-specs"]);
  assert!(crate_out.status.success(), "{}", String::from_utf8_lossy(&crate_out.stderr));
  let crate_sel: Value = serde_json::from_slice(&crate_out.stdout).unwrap();
  assert!(json_strings(&crate_sel, "full").is_empty(), "expected no full check: {crate_sel}");
  assert_eq!(json_strings(&crate_sel, "typecheck"), vec![
    "crates/actor/kernel/specs/impl/shared_impl.qnt",
    "crates/actor/kernel/specs/interface/foo_contract.qnt",
  ]);

  // Registered mode (quint-verify-pr): Apalache full list is empty; moved+renamed spec is
  // typecheck-only.
  let reg_out = run_bin(root, &["--base", "HEAD^1", "--select-registered"]);
  assert!(reg_out.status.success(), "{}", String::from_utf8_lossy(&reg_out.stderr));
  let reg_sel: Value = serde_json::from_slice(&reg_out.stdout).unwrap();
  assert!(json_strings(&reg_sel, "full").is_empty(), "expected Apalache skip: {reg_sel}");
  assert_eq!(json_strings(&reg_sel, "typecheck"), vec!["crates/actor/kernel/specs/interface/foo_contract.qnt"]);
}

#[test]
fn move_rename_with_semantic_edit_or_reg_change_still_runs_full_verify() {
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  setup_workspace_repo(root, &["crates/actor/bundle", "crates/actor/kernel"]);
  write(root, "crates/actor/bundle/specs/foo.qnt", "module foo {\n  val x = 1\n}\n");
  write(root, "crates/actor/bundle/specs/bar.qnt", "module bar {\n  val y = 1\n}\n");
  write(
    root,
    "quint-verify/foo.json",
    r#"{"spec": "crates/actor/bundle/specs/foo.qnt", "invariants": ["inv"], "max_steps": 5, "timeout_sec": 30}"#,
  );
  write(
    root,
    "quint-verify/bar.json",
    r#"{"spec": "crates/actor/bundle/specs/bar.qnt", "invariants": ["inv"], "max_steps": 5, "timeout_sec": 30}"#,
  );
  commit(root, "base");

  // foo: moved + renamed + 1-line semantic edit (1 -> 2).
  // bar: moved + renamed + registration max_steps changed (5 -> 6).
  fs::remove_file(root.join("crates/actor/bundle/specs/foo.qnt")).unwrap();
  fs::remove_file(root.join("crates/actor/bundle/specs/bar.qnt")).unwrap();
  fs::remove_file(root.join("quint-verify/foo.json")).unwrap();
  fs::remove_file(root.join("quint-verify/bar.json")).unwrap();
  write(root, "crates/actor/kernel/specs/interface/foo_contract.qnt", "module foo {\n  val x = 2\n}\n");
  write(root, "crates/actor/kernel/specs/impl/bar_impl.qnt", "module bar {\n  val y = 1\n}\n");
  write(
    root,
    "quint-verify/foo_contract.json",
    r#"{"spec": "crates/actor/kernel/specs/interface/foo_contract.qnt", "invariants": ["inv"], "max_steps": 5, "timeout_sec": 30}"#,
  );
  write(
    root,
    "quint-verify/bar_impl.json",
    r#"{"spec": "crates/actor/kernel/specs/impl/bar_impl.qnt", "invariants": ["inv"], "max_steps": 6, "timeout_sec": 30}"#,
  );
  commit(root, "move rename with semantic and reg edits");

  let reg_out = run_bin(root, &["--base", "HEAD^1", "--select-registered"]);
  assert!(reg_out.status.success(), "{}", String::from_utf8_lossy(&reg_out.stderr));
  let reg_sel: Value = serde_json::from_slice(&reg_out.stdout).unwrap();
  assert_eq!(json_strings(&reg_sel, "full"), vec![
    "crates/actor/kernel/specs/impl/bar_impl.qnt",
    "crates/actor/kernel/specs/interface/foo_contract.qnt"
  ]);
  assert!(json_strings(&reg_sel, "typecheck").is_empty());
}

#[test]
fn renamed_registered_spec_without_explicit_main_still_runs_full_verify() {
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  setup_workspace_repo(root, &["crates/actor/bundle", "crates/actor/kernel"]);
  write(root, "crates/actor/bundle/specs/foo.qnt", "module helper { val k = 1 }\nmodule foo { val x = 1 }\n");
  write(
    root,
    "quint-verify/foo.json",
    r#"{"spec": "crates/actor/bundle/specs/foo.qnt", "invariants": ["inv"], "max_steps": 5, "timeout_sec": 30}"#,
  );
  commit(root, "base without explicit main");

  fs::remove_file(root.join("crates/actor/bundle/specs/foo.qnt")).unwrap();
  fs::remove_file(root.join("quint-verify/foo.json")).unwrap();
  write(
    root,
    "crates/actor/kernel/specs/interface/foo_contract.qnt",
    "module helper { val k = 1 }\nmodule foo { val x = 1 }\n",
  );
  write(
    root,
    "quint-verify/foo_contract.json",
    r#"{"spec": "crates/actor/kernel/specs/interface/foo_contract.qnt", "invariants": ["inv"], "max_steps": 5, "timeout_sec": 30}"#,
  );
  commit(root, "rename without explicit main");

  let reg_out = run_bin(root, &["--base", "HEAD^1", "--select-registered"]);
  assert!(reg_out.status.success(), "{}", String::from_utf8_lossy(&reg_out.stderr));
  let reg_sel: Value = serde_json::from_slice(&reg_out.stdout).unwrap();
  assert_eq!(json_strings(&reg_sel, "full"), vec!["crates/actor/kernel/specs/interface/foo_contract.qnt"]);
  assert!(json_strings(&reg_sel, "typecheck").is_empty());
}

#[test]
fn renamed_multi_module_spec_changing_effective_sim_module_runs_full_check() {
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  setup_workspace_repo(root, &["crates/actor/bundle", "crates/actor/kernel"]);
  let multi_mod = "module foo { val x = 1 }\nmodule bar { val y = 2 }\n";
  // 1. Registered multi-module spec with pinned `main: "foo"` renamed `foo.qnt` ->
  //    `bar_contract.qnt`: `scripts/quint-check-specs.sh::main_module` switches from `foo` to `bar`
  //    -> must run full!
  write(root, "crates/actor/bundle/specs/foo.qnt", multi_mod);
  write(
    root,
    "quint-verify/foo.json",
    r#"{"spec": "crates/actor/bundle/specs/foo.qnt", "main": "foo", "invariants": ["inv"], "max_steps": 5, "timeout_sec": 30}"#,
  );
  // 2. Registered multi-module spec with pinned `main: "foo"` renamed `foo2.qnt` ->
  //    `foo2_contract.qnt` where `foo2` is preserved as effective simulation module -> typecheck
  //    only!
  let multi_mod2 = "module helper { val h = 1 }\nmodule foo2 { val x = 1 }\n";
  write(root, "crates/actor/bundle/specs/foo2.qnt", multi_mod2);
  write(
    root,
    "quint-verify/foo2.json",
    r#"{"spec": "crates/actor/bundle/specs/foo2.qnt", "main": "foo2", "invariants": ["inv"], "max_steps": 5, "timeout_sec": 30}"#,
  );
  commit(root, "base multi-module specs");

  fs::remove_file(root.join("crates/actor/bundle/specs/foo.qnt")).unwrap();
  fs::remove_file(root.join("quint-verify/foo.json")).unwrap();
  write(root, "crates/actor/kernel/specs/interface/bar_contract.qnt", multi_mod);
  write(
    root,
    "quint-verify/bar_contract.json",
    r#"{"spec": "crates/actor/kernel/specs/interface/bar_contract.qnt", "main": "foo", "invariants": ["inv"], "max_steps": 5, "timeout_sec": 30}"#,
  );

  fs::remove_file(root.join("crates/actor/bundle/specs/foo2.qnt")).unwrap();
  fs::remove_file(root.join("quint-verify/foo2.json")).unwrap();
  write(root, "crates/actor/kernel/specs/interface/foo2_contract.qnt", multi_mod2);
  write(
    root,
    "quint-verify/foo2_contract.json",
    r#"{"spec": "crates/actor/kernel/specs/interface/foo2_contract.qnt", "main": "foo2", "invariants": ["inv"], "max_steps": 5, "timeout_sec": 30}"#,
  );
  commit(root, "rename multi-module specs");

  let crate_sel = run_select_crate_specs(root, "HEAD^1");
  assert_eq!(
    json_strings(&crate_sel, "full"),
    vec!["crates/actor/kernel/specs/interface/bar_contract.qnt"],
    "changing effective simulation module from foo to bar must run full check: {crate_sel}"
  );
  assert_eq!(
    json_strings(&crate_sel, "typecheck"),
    vec!["crates/actor/kernel/specs/interface/foo2_contract.qnt"],
    "preserving effective simulation module foo2 stays typecheck-only: {crate_sel}"
  );
}

#[test]
fn renamed_spec_matching_or_obscured_by_imported_module_runs_full_check() {
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  setup_workspace_repo(root, &["crates/actor/bundle", "crates/actor/kernel"]);

  write(root, "crates/actor/bundle/specs/leaf.qnt", "module leaf { val l = 1 }\n");
  write(root, "crates/actor/bundle/specs/mid.qnt", "module mid {\n  import leaf.* from \"./leaf\"\n  val m = l\n}\n");
  // 1. Direct imported module collision: `foo.qnt` defines only `module foo` and imports `mid`.
  //    Renaming `foo.qnt` -> `mid_contract.qnt` changes `main_module` from `foo` to `mid`.
  let direct_spec = "module foo {\n  import mid.* from \"./mid\"\n  val x = m\n}\n";
  write(root, "crates/actor/bundle/specs/foo.qnt", direct_spec);
  write(
    root,
    "quint-verify/foo.json",
    r#"{"spec": "crates/actor/bundle/specs/foo.qnt", "main": "foo", "invariants": ["inv"], "max_steps": 5, "timeout_sec": 30}"#,
  );

  // 2. Transitive imported module collision: `bar.qnt` imports `mid` -> `leaf`. Renaming `bar.qnt`
  //    -> `leaf_contract.qnt` changes `main_module` from `bar` to `leaf`.
  let trans_spec = "module bar {\n  import mid.* from \"./mid\"\n  val y = m\n}\n";
  write(root, "crates/actor/bundle/specs/bar.qnt", trans_spec);
  write(
    root,
    "quint-verify/bar.json",
    r#"{"spec": "crates/actor/bundle/specs/bar.qnt", "main": "bar", "invariants": ["inv"], "max_steps": 5, "timeout_sec": 30}"#,
  );

  // 3. Unrelated rename on a single-declared-module spec with imports: total IR module count is
  //    > 1 (`baz`, `mid`, `leaf`), so `main_module` becomes unresolved without a matching reg.
  let unreg_spec = "module baz {\n  import mid.* from \"./mid\"\n  val z = m\n}\n";
  write(root, "crates/actor/bundle/specs/baz.qnt", unreg_spec);

  // 4. Positive control: `qux.qnt` importing `mid` renamed to `qux_contract.qnt` keeps `qux`.
  let ok_spec = "module qux {\n  import mid.* from \"./mid\"\n  val q = m\n}\n";
  write(root, "crates/actor/bundle/specs/qux.qnt", ok_spec);
  commit(root, "base imported-module specs");

  fs::remove_file(root.join("crates/actor/bundle/specs/foo.qnt")).unwrap();
  fs::remove_file(root.join("quint-verify/foo.json")).unwrap();
  write(
    root,
    "crates/actor/kernel/specs/interface/mid_contract.qnt",
    "module foo {\n  import mid.* from \"../../../bundle/specs/mid\"\n  val x = m\n}\n",
  );
  write(
    root,
    "quint-verify/mid_contract.json",
    r#"{"spec": "crates/actor/kernel/specs/interface/mid_contract.qnt", "main": "foo", "invariants": ["inv"], "max_steps": 5, "timeout_sec": 30}"#,
  );

  fs::remove_file(root.join("crates/actor/bundle/specs/bar.qnt")).unwrap();
  fs::remove_file(root.join("quint-verify/bar.json")).unwrap();
  write(
    root,
    "crates/actor/kernel/specs/interface/leaf_contract.qnt",
    "module bar {\n  import mid.* from \"../../../bundle/specs/mid\"\n  val y = m\n}\n",
  );
  write(
    root,
    "quint-verify/leaf_contract.json",
    r#"{"spec": "crates/actor/kernel/specs/interface/leaf_contract.qnt", "main": "bar", "invariants": ["inv"], "max_steps": 5, "timeout_sec": 30}"#,
  );

  fs::remove_file(root.join("crates/actor/bundle/specs/baz.qnt")).unwrap();
  write(
    root,
    "crates/actor/kernel/specs/interface/other_contract.qnt",
    "module baz {\n  import mid.* from \"../../../bundle/specs/mid\"\n  val z = m\n}\n",
  );

  fs::remove_file(root.join("crates/actor/bundle/specs/qux.qnt")).unwrap();
  write(
    root,
    "crates/actor/kernel/specs/interface/qux_contract.qnt",
    "module qux {\n  import mid.* from \"../../../bundle/specs/mid\"\n  val q = m\n}\n",
  );
  commit(root, "rename specs with imported modules");

  let crate_sel = run_select_crate_specs(root, "HEAD^1");
  assert_eq!(
    json_strings(&crate_sel, "full"),
    vec![
      "crates/actor/kernel/specs/interface/leaf_contract.qnt",
      "crates/actor/kernel/specs/interface/mid_contract.qnt",
      "crates/actor/kernel/specs/interface/other_contract.qnt",
    ],
    "renames colliding with or obscured by imported IR modules must run full check: {crate_sel}"
  );
  assert_eq!(
    json_strings(&crate_sel, "typecheck"),
    vec!["crates/actor/kernel/specs/interface/qux_contract.qnt"],
    "preserving effective simulation module qux stays typecheck-only: {crate_sel}"
  );
}
