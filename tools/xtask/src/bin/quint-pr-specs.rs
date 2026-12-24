// SPDX-License-Identifier: Apache-2.0
//! Selects and checks pull-request Quint specs by content (Refs #1352, #2184, #2228).
//!
//! Default mode (`quint-pr-specs --base <rev>`, used by `ci.yml`):
//! - Runs `./node_modules/.bin/quint typecheck` directly for workspace crate `specs/**/*.qnt` files
//!   whose comment-stripped content, transitive imports, and registration (excluding `spec` path)
//!   match a spec on `<rev>` (including pure moves and renames).
//! - Runs `scripts/quint-check-specs.sh` for specs whose content, transitive imports, or
//!   registration changed, or that cannot be read or compared.
//!
//! Machine-readable modes (used by `scripts/quint_pr_changed.py` and history verification):
//! - `quint-pr-specs [--root <dir>] --base <rev> [--head <rev>] --select-registered`
//! - `quint-pr-specs [--root <dir>] --base <rev> [--head <rev>] --select-crate-specs`

use std::{
  collections::BTreeSet,
  env, fs,
  path::{Path, PathBuf},
  process::{Command, ExitCode, Stdio},
  sync::{
    atomic::{AtomicUsize, Ordering},
    Mutex,
  },
  thread,
};

use quint_pr_specs_domain::{verdict, SpecChange, Verdict};
use serde_json::json;
use workflow_verify::{
  quint_content::{load_registrations, select_specs, FileTree, GitTree, Selection, WorkTree},
  workspace_crates::{find_crate_for_path, load_product_crates, WorkspaceCrate},
};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
  RunCi,
  SelectCrateSpecs,
  SelectRegistered,
}

struct CliArgs {
  root: PathBuf,
  base: String,
  head: Option<String>,
  mode: Mode,
}

fn parse_args(args: &[String]) -> Result<CliArgs, ()> {
  if args.is_empty() {
    return Err(());
  }
  let mut root = PathBuf::from(".");
  let mut base: Option<String> = None;
  let mut head: Option<String> = None;
  let mut mode = Mode::RunCi;
  let mut i = 0;

  while i < args.len() {
    match args[i].as_str() {
      | "--base" => {
        let Some(val) = args.get(i + 1) else {
          return Err(());
        };
        if base.is_some() {
          return Err(());
        }
        base = Some(val.clone());
        i += 2;
      },
      | "--root" => {
        let Some(val) = args.get(i + 1) else {
          return Err(());
        };
        root = PathBuf::from(val);
        i += 2;
      },
      | "--head" => {
        let Some(val) = args.get(i + 1) else {
          return Err(());
        };
        head = Some(val.clone());
        i += 2;
      },
      | "--select-registered" => {
        if mode != Mode::RunCi {
          return Err(());
        }
        mode = Mode::SelectRegistered;
        i += 1;
      },
      | "--select-crate-specs" => {
        if mode != Mode::RunCi {
          return Err(());
        }
        mode = Mode::SelectCrateSpecs;
        i += 1;
      },
      | _ => return Err(()),
    }
  }

  let Some(base) = base else {
    return Err(());
  };
  if mode == Mode::RunCi && head.is_some() {
    return Err(());
  }
  Ok(CliArgs { root, base, head, mode })
}

fn main() -> ExitCode {
  let raw_args: Vec<String> = env::args().skip(1).collect();
  let cli = match parse_args(&raw_args) {
    | Ok(cli) => cli,
    | Err(()) => {
      eprintln!("quint-pr-specs: usage: quint-pr-specs --base <rev>");
      return ExitCode::from(2);
    },
  };

  match cli.mode {
    | Mode::RunCi => run_ci(&cli.root, &cli.base),
    | Mode::SelectCrateSpecs => run_select_crate_specs(&cli.root, &cli.base, cli.head.as_deref()),
    | Mode::SelectRegistered => run_select_registered(&cli.root, &cli.base, cli.head.as_deref()),
  }
}

fn run_ci(root: &Path, base: &str) -> ExitCode {
  let selection = match compute_crate_selection(root, base, None) {
    | Ok(selection) => selection,
    | Err(reason) => {
      eprintln!("quint-pr-specs: {reason}");
      return ExitCode::from(1);
    },
  };

  for deleted in &selection.deleted {
    println!("quint-pr-specs: {deleted} is deleted");
  }

  if selection.full.is_empty() && selection.typecheck.is_empty() {
    println!("quint-pr-specs: the pull request changes no crate specs/*.qnt; the hourly run on main checks every spec");
    return ExitCode::SUCCESS;
  }

  if !selection.typecheck.is_empty() {
    println!("quint-pr-specs: typechecking {}", selection.typecheck.join(" "));
    if let Err(reason) = run_typechecks(root, &selection.typecheck) {
      eprintln!("quint-pr-specs: {reason}");
      return ExitCode::from(1);
    }
  }

  if !selection.full.is_empty() {
    println!("quint-pr-specs: checking {}", selection.full.join(" "));
    match Command::new("bash").current_dir(root).arg("scripts/quint-check-specs.sh").args(&selection.full).status() {
      | Ok(status) if status.success() => {},
      | Ok(status) => {
        eprintln!("quint-pr-specs: scripts/quint-check-specs.sh failed: {status}");
        return ExitCode::from(1);
      },
      | Err(err) => {
        eprintln!("quint-pr-specs: cannot run scripts/quint-check-specs.sh: {err}");
        return ExitCode::from(1);
      },
    }
  }

  ExitCode::SUCCESS
}

fn run_select_crate_specs(root: &Path, base: &str, head: Option<&str>) -> ExitCode {
  match compute_crate_selection(root, base, head) {
    | Ok(selection) => {
      let out = json!({
        "full": selection.full,
        "typecheck": selection.typecheck,
        "deleted": selection.deleted,
      });
      println!("{out}");
      ExitCode::SUCCESS
    },
    | Err(reason) => {
      eprintln!("quint-pr-specs: {reason}");
      ExitCode::from(1)
    },
  }
}

fn run_select_registered(root: &Path, base: &str, head: Option<&str>) -> ExitCode {
  match compute_registered_selection(root, base, head) {
    | Ok(selection) => {
      let out = json!({
        "full": selection.full,
        "typecheck": selection.typecheck,
      });
      println!("{out}");
      ExitCode::SUCCESS
    },
    | Err(reason) => {
      eprintln!("quint-pr-specs: {reason}");
      ExitCode::from(1)
    },
  }
}

fn compute_crate_selection(root: &Path, base: &str, head: Option<&str>) -> Result<Selection, String> {
  let head_rev = head.unwrap_or("HEAD");
  let changed_paths = changed(root, base, head_rev)?;
  let mut base_tree = GitTree::new(root.to_path_buf(), base)?;
  let base_crate_specs = discover_git_crate_specs(&mut base_tree)?;

  if let Some(head_rev) = head {
    let mut head_tree = GitTree::new(root.to_path_buf(), head_rev)?;
    let target_specs = discover_git_crate_specs(&mut head_tree)?;
    let typecheck_covered: BTreeSet<String> = target_specs.iter().cloned().collect();
    let mut selection = select_specs(
      &mut base_tree,
      &mut head_tree,
      &changed_paths,
      &target_specs,
      &base_crate_specs,
      &typecheck_covered,
    )?;
    let head_set: BTreeSet<&str> = target_specs.iter().map(String::as_str).collect();
    for path in &changed_paths {
      if !head_set.contains(path.as_str())
        && is_git_crate_spec(&mut base_tree, path)?
        && verdict(SpecChange {
          target_spec:               true,
          present:                   false,
          touched:                   true,
          comparable:                true,
          content_matches_base:      false,
          registration_matches_base: false,
          typecheck_covered:         true,
        }) == Verdict::Deleted
      {
        selection.deleted.push(path.clone());
      }
    }
    selection.deleted.sort();
    return Ok(selection);
  }

  let crates = load_product_crates(root)?;
  let target_specs = discover_worktree_crate_specs(root, &crates)?;
  let typecheck_covered: BTreeSet<String> = target_specs.iter().cloned().collect();
  let mut head_tree = WorkTree::new(root.to_path_buf());
  let mut selection =
    select_specs(&mut base_tree, &mut head_tree, &changed_paths, &target_specs, &base_crate_specs, &typecheck_covered)?;

  for path in &changed_paths {
    let present = root.join(path).is_file();
    if !present
      && crate_spec(root, base, path, false, &crates)
      && verdict(SpecChange {
        target_spec:               true,
        present:                   false,
        touched:                   true,
        comparable:                true,
        content_matches_base:      false,
        registration_matches_base: false,
        typecheck_covered:         true,
      }) == Verdict::Deleted
    {
      selection.deleted.push(path.clone());
    }
  }
  selection.deleted.sort();
  Ok(selection)
}

fn compute_registered_selection(root: &Path, base: &str, head: Option<&str>) -> Result<Selection, String> {
  let head_rev = head.unwrap_or("HEAD");
  let changed_paths = changed(root, base, head_rev)?;
  let mut base_tree = GitTree::new(root.to_path_buf(), base)?;
  let base_regs = load_registrations(&mut base_tree)?;
  let base_candidates: Vec<String> = base_regs.by_spec.keys().cloned().collect();

  if let Some(head_rev) = head {
    let mut head_tree = GitTree::new(root.to_path_buf(), head_rev)?;
    let head_regs = load_registrations(&mut head_tree)?;
    let target_specs: Vec<String> = head_regs.by_spec.keys().cloned().collect();
    let typecheck_covered: BTreeSet<String> = discover_git_crate_specs(&mut head_tree)?.into_iter().collect();
    select_specs(&mut base_tree, &mut head_tree, &changed_paths, &target_specs, &base_candidates, &typecheck_covered)
  } else {
    let mut head_tree = WorkTree::new(root.to_path_buf());
    let head_regs = load_registrations(&mut head_tree)?;
    let target_specs: Vec<String> = head_regs.by_spec.keys().cloned().collect();
    let crates = load_product_crates(root)?;
    let typecheck_covered: BTreeSet<String> = discover_worktree_crate_specs(root, &crates)?.into_iter().collect();
    select_specs(&mut base_tree, &mut head_tree, &changed_paths, &target_specs, &base_candidates, &typecheck_covered)
  }
}

fn run_typechecks(root: &Path, specs: &[String]) -> Result<(), String> {
  let quint = root.join("node_modules/.bin/quint");
  let max_cpus = thread::available_parallelism().map(usize::from).unwrap_or(1);
  let requested =
    env::var("QUINT_CHECK_JOBS").ok().and_then(|s| s.parse::<usize>().ok()).filter(|&n| n > 0).unwrap_or(4);
  let workers = requested.min(max_cpus).min(specs.len()).max(1);

  let next = AtomicUsize::new(0);
  let failures: Mutex<Vec<String>> = Mutex::new(Vec::new());

  thread::scope(|scope| {
    for _ in 0..workers {
      scope.spawn(|| loop {
        let idx = next.fetch_add(1, Ordering::Relaxed);
        if idx >= specs.len() {
          break;
        }
        let spec = &specs[idx];
        match Command::new(&quint).current_dir(root).args(["typecheck", spec]).output() {
          | Ok(out) if out.status.success() => {},
          | Ok(out) => {
            let stdout = String::from_utf8_lossy(&out.stdout);
            let stderr = String::from_utf8_lossy(&out.stderr);
            let msg = format!(
              "quint typecheck failed for {spec} ({}): {}{}",
              out.status,
              stdout.trim(),
              if stderr.trim().is_empty() { String::new() } else { format!("\n{}", stderr.trim()) }
            );
            if let Ok(mut guard) = failures.lock() {
              guard.push(msg);
            }
          },
          | Err(err) => {
            if let Ok(mut guard) = failures.lock() {
              guard.push(format!("cannot run {} typecheck {spec}: {err}", quint.display()));
            }
          },
        }
      });
    }
  });

  let failures = failures.into_inner().map_err(|_| "typecheck worker panicked".to_string())?;
  if failures.is_empty() {
    Ok(())
  } else {
    Err(failures.join("\n"))
  }
}

/// The paths `git diff <base> <head>` names, renames split into a deletion and an addition.
fn changed(root: &Path, base: &str, head: &str) -> Result<BTreeSet<String>, String> {
  let output = Command::new("git")
    .arg("-C")
    .arg(root)
    .args(["diff", "-z", "--name-only", "--no-renames", base, head, "--"])
    .output()
    .map_err(|err| format!("cannot run git diff: {err}"))?;
  if !output.status.success() {
    return Err(format!("cannot diff {base} against {head}: {}", String::from_utf8_lossy(&output.stderr).trim()));
  }
  let text = String::from_utf8(output.stdout).map_err(|_| "git diff printed a non-UTF-8 path".to_string())?;
  Ok(text.split('\0').filter(|path| !path.is_empty()).map(str::to_string).collect())
}

fn is_valid_spec_rel_path(rel: &str) -> bool {
  !rel.is_empty() && rel.ends_with(".qnt") && rel.split('/').all(|seg| !seg.is_empty() && !seg.starts_with('.'))
}

fn is_spec_under_specs(rest: &str) -> bool {
  let Some(rel) = rest.strip_prefix("specs/") else {
    return false;
  };
  is_valid_spec_rel_path(rel)
}

fn collect_worktree_specs(specs_dir: &Path, dir: &Path, prefix: &str, out: &mut Vec<String>) -> Result<(), String> {
  let entries = fs::read_dir(dir).map_err(|err| format!("cannot read {}: {err}", dir.display()))?;
  for entry in entries {
    let entry = entry.map_err(|err| format!("cannot read entry in {}: {err}", dir.display()))?;
    let name = entry.file_name().to_string_lossy().into_owned();
    if name.is_empty() || name.starts_with('.') {
      continue;
    }
    let path = entry.path();
    let file_type = entry.file_type().map_err(|err| format!("cannot stat {}: {err}", path.display()))?;
    if file_type.is_dir() {
      collect_worktree_specs(specs_dir, &path, prefix, out)?;
    } else if file_type.is_file() && name.ends_with(".qnt") {
      let rel = path
        .strip_prefix(specs_dir)
        .map_err(|err| format!("strip_prefix failed for {}: {err}", path.display()))?
        .to_string_lossy()
        .replace('\\', "/");
      if is_valid_spec_rel_path(&rel) {
        out.push(format!("{prefix}/specs/{rel}"));
      }
    }
  }
  Ok(())
}

fn discover_worktree_crate_specs(root: &Path, crates: &[WorkspaceCrate]) -> Result<Vec<String>, String> {
  let mut specs = Vec::new();
  for krate in crates {
    let specs_dir = root.join(&krate.rel_dir).join("specs");
    if !specs_dir.is_dir() {
      continue;
    }
    collect_worktree_specs(&specs_dir, &specs_dir, &krate.rel_dir, &mut specs)?;
  }
  specs.sort();
  Ok(specs)
}

fn is_git_crate_spec(tree: &mut GitTree, path: &str) -> Result<bool, String> {
  if !path.starts_with("crates/") {
    return Ok(false);
  }
  let Some((crate_dir, rel)) = path.rsplit_once("/specs/") else {
    return Ok(false);
  };
  if !crate_dir.starts_with("crates/") || !is_valid_spec_rel_path(rel) {
    return Ok(false);
  }
  Ok(tree.read_file(&format!("{crate_dir}/Cargo.toml"))?.is_some())
}

fn discover_git_crate_specs(tree: &mut GitTree) -> Result<Vec<String>, String> {
  let all_qnt = tree.list_qnt_files()?;
  let mut specs = Vec::new();
  for path in all_qnt {
    if is_git_crate_spec(tree, &path)? {
      specs.push(path);
    }
  }
  specs.sort();
  Ok(specs)
}

/// Whether `path` is `<crate>/specs/<rel>.qnt` for a workspace crate under `crates/`.
/// When `present` is false and the crate moved or was removed since `base` (e.g. a flat-to-grouped
/// layout migration PR), checks whether `base` had `<crate_dir>/Cargo.toml`.
fn crate_spec(root: &Path, base: &str, path: &str, present: bool, crates: &[WorkspaceCrate]) -> bool {
  if let Some((_, rest)) = find_crate_for_path(crates, path) {
    if is_spec_under_specs(rest) {
      return true;
    }
  }
  if present || !path.starts_with("crates/") {
    return false;
  }
  let Some((crate_dir, rel)) = path.rsplit_once("/specs/") else {
    return false;
  };
  if !crate_dir.starts_with("crates/") || !is_valid_spec_rel_path(rel) {
    return false;
  }
  Command::new("git")
    .arg("-C")
    .arg(root)
    .args(["cat-file", "-e", &format!("{base}:{crate_dir}/Cargo.toml")])
    .stdout(Stdio::null())
    .stderr(Stdio::null())
    .status()
    .is_ok_and(|status| status.success())
}
