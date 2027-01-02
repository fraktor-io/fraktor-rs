// SPDX-License-Identifier: Apache-2.0
//! `xtask lean-lint`, `xtask lean-check`, and `xtask lean-seed-layer1` (#2129).
//!
//! Provides fast local single-target Lean 4.36 static lint (~0.1s, works without Layer 1) and
//! single-target Lean 4.36 typecheck/axiom verification (~5-10s) reusing the read-only shared
//! `lean-layer1` store (`$HOME/.cache/lean/layer1` or `$FRAKTOR_LEAN_LAYER1_STORE`).

use std::{
  env, fs,
  path::{Path, PathBuf},
  process::{Command, ExitCode, Stdio},
};

use lean_layer1::{probe_store, resolve_local_store, Decision, StoreProbe};

use crate::lean_omega;

mod runner;
mod seed;
pub(crate) mod static_lint;
mod targets;

use runner::{build_invocations, execute_invocations, print_dry_run, RunOptions};
use seed::{run_seed, SeedArgs};
use static_lint::lint_file;
use targets::{load_targets, plan_target_dag, resolve_requested, target_own_files, LocalModule, Res};

const SEED_HINT_CMD: &str = "tools/lean/scripts/build.sh seed-layer1";

#[derive(Default)]
struct CliOptions {
  root:             Option<PathBuf>,
  store:            Option<PathBuf>,
  static_only:      bool,
  no_layer1:        bool,
  skip_static_lint: bool,
  allow_warnings:   bool,
  dry_run:          bool,
  targets:          Vec<String>,
}

fn parse_common_args(args: &[String], usage: &str) -> Result<CliOptions, String> {
  let mut opts = CliOptions::default();
  let mut i = 0;
  while i < args.len() {
    match args[i].as_str() {
      | "--root" => {
        i += 1;
        opts.root = Some(PathBuf::from(args.get(i).ok_or("--root requires <dir>")?));
      },
      | "--store" => {
        i += 1;
        opts.store = Some(PathBuf::from(args.get(i).ok_or("--store requires <dir>")?));
      },
      | "--static-only" => opts.static_only = true,
      | "--no-layer1" => opts.no_layer1 = true,
      | "--skip-static-lint" => opts.skip_static_lint = true,
      | "--allow-warnings" => opts.allow_warnings = true,
      | "--dry-run" => opts.dry_run = true,
      | "-h" | "--help" => return Err(usage.to_string()),
      | flag if flag.starts_with('-') => return Err(format!("unknown option `{flag}`\n{usage}")),
      | target => opts.targets.push(target.to_string()),
    }
    i += 1;
  }
  Ok(opts)
}

fn resolve_repo_root(explicit: Option<&Path>) -> Res<PathBuf> {
  let root = match explicit {
    | Some(p) => p.to_path_buf(),
    | None => env::current_dir()?,
  };
  Ok(root.canonicalize().unwrap_or(root))
}

fn resolve_threads() -> usize {
  env::var("LEAN_NUM_THREADS").ok().and_then(|v| v.parse::<usize>().ok()).filter(|&n| n > 0).unwrap_or(4)
}

fn run_static_lint(files: &[LocalModule]) -> Res<usize> {
  let mut total = 0usize;
  for file in files {
    let text = fs::read_to_string(&file.abs_path)?;
    let findings = lint_file(&file.rel_path, &text, file.generated);
    for finding in &findings {
      eprintln!("{}", finding.format());
    }
    total += findings.len();
  }
  println!("lean static lint: checked {} file(s), {} violation(s)", files.len(), total);
  Ok(total)
}

fn command_succeeds(program: &str, args: &[&str]) -> bool {
  Command::new(program)
    .args(args)
    .stdout(Stdio::null())
    .stderr(Stdio::null())
    .status()
    .map(|s| s.success())
    .unwrap_or(false)
}

fn build_python_command(needs_yaml: bool) -> Command {
  if needs_yaml && !command_succeeds("python3", &["-c", "import yaml"]) && command_succeeds("uv", &["--version"]) {
    let mut cmd = Command::new("uv");
    cmd.arg("run");
    if command_succeeds("uv", &["run", "--offline", "--with", "pyyaml", "python3", "-c", "import yaml"]) {
      cmd.arg("--offline");
    }
    cmd.args(["--with", "pyyaml", "python3"]);
    return cmd;
  }
  Command::new("python3")
}

fn run_python_check(root: &Path, script_rel: &str, needs_yaml: bool) -> Res<bool> {
  let script = root.join(script_rel);
  if !script.is_file() {
    return Ok(true);
  }
  let status = build_python_command(needs_yaml).arg(&script).arg("--root").arg(root).status()?;
  Ok(status.success())
}

fn run_repo_hygiene_checks(root: &Path, target_files: &[LocalModule]) -> Res<bool> {
  let mut ok = true;
  if !run_python_check(root, "scripts/check_lean_targets.py", true)? {
    ok = false;
  }
  if !run_python_check(root, "scripts/check_lean_axioms_isolation.py", false)? {
    ok = false;
  }
  let omega_paths: Vec<String> = target_files.iter().map(|f| f.rel_path.clone()).collect();
  if !omega_paths.is_empty() {
    ok &= lean_omega::check(root, None, &omega_paths).unwrap_or_else(|err| {
      eprintln!("error: {err}");
      false
    });
  }
  Ok(ok)
}

fn format_missing_layer1_hint(store: &Path, probe: &StoreProbe) -> String {
  let key_desc = probe.key.as_deref().unwrap_or("<unavailable>");
  let mut msg = format!(
    "Layer 1 store is not ready (reason: {}, store: {}, expected: {}).",
    probe.decision.code(),
    store.display(),
    probe.dir.display()
  );
  if let Some(err) = &probe.key_error {
    msg.push_str(&format!("\n  key error: {err}"));
  }
  msg.push_str(&format!(
    "\n  hint: seed the shared local Layer 1 store once (key {key_desc}) with:\n    {SEED_HINT_CMD}\n  \
     (or set FRAKTOR_LEAN_LAYER1_STORE to an existing verified Layer 1 store)"
  ));
  msg
}

fn run_layer1_check(
  root: &Path,
  all_targets: &std::collections::BTreeMap<String, targets::LeanTarget>,
  requested: &[&targets::LeanTarget],
  store_dir: &Path,
  opts: &CliOptions,
) -> Res<bool> {
  let dag = plan_target_dag(root, all_targets, requested)?;
  let scratch = tempfile::TempDir::new()?;
  let run_opts = RunOptions { warnings_as_errors: !opts.allow_warnings, threads: resolve_threads() };
  let invocations = build_invocations(&dag, store_dir, scratch.path(), run_opts)?;
  if opts.dry_run {
    print_dry_run(&invocations, store_dir);
    return Ok(true);
  }
  println!(
    "lean-check: compiling {} module(s) into scratch dir using read-only Layer 1 store {}",
    invocations.len(),
    store_dir.display()
  );
  let passed = execute_invocations(&invocations)?;
  if passed {
    println!("lean-check: PASS ({} module(s))", invocations.len());
  }
  Ok(passed)
}

pub(crate) fn execute_lint(args: &[String]) -> ExitCode {
  const USAGE: &str =
    "usage: xtask lean-lint [--root DIR] [--store DIR] [--static-only] [--no-layer1] [--allow-warnings] [--dry-run] <Target...>";
  let opts = match parse_common_args(args, USAGE) {
    | Ok(o) => o,
    | Err(msg) => {
      eprintln!("{msg}");
      return ExitCode::from(2);
    },
  };
  match execute_lint_inner(&opts) {
    | Ok(true) => ExitCode::SUCCESS,
    | Ok(false) => ExitCode::FAILURE,
    | Err(err) => {
      eprintln!("lean-lint: {err}");
      ExitCode::from(2)
    },
  }
}

fn execute_lint_inner(opts: &CliOptions) -> Res<bool> {
  let root = resolve_repo_root(opts.root.as_deref())?;
  let all_targets = load_targets(&root)?;
  let requested = resolve_requested(&all_targets, &opts.targets)?;
  let own_files = target_own_files(&root, &all_targets, &requested)?;

  let mut ok = run_static_lint(&own_files)? == 0;
  if !opts.static_only && !run_repo_hygiene_checks(&root, &own_files)? {
    ok = false;
  }
  if opts.static_only || opts.no_layer1 {
    return Ok(ok);
  }

  let store = resolve_local_store(
    opts.store.as_deref(),
    env::var_os("FRAKTOR_LEAN_LAYER1_STORE").as_deref(),
    env::var_os("HOME").or_else(|| env::var_os("USERPROFILE")).as_deref(),
  )
  .map_err(|e| format!("failed to resolve Layer 1 store: {e}"))?;
  let probe = probe_store(&root, &store);
  if probe.decision == Decision::Use {
    if !run_layer1_check(&root, &all_targets, &requested, &probe.dir, opts)? {
      ok = false;
    }
  } else {
    println!("lean-lint: {}", format_missing_layer1_hint(&store, &probe));
    println!("lean-lint: static checks completed without Layer 1; run `tools/lean/scripts/build.sh check <Target>` after seeding for full Lean 4.36 typechecking.");
  }
  Ok(ok)
}

pub(crate) fn execute_check(args: &[String]) -> ExitCode {
  const USAGE: &str =
    "usage: xtask lean-check [--root DIR] [--store DIR] [--skip-static-lint] [--allow-warnings] [--dry-run] <Target...>";
  let opts = match parse_common_args(args, USAGE) {
    | Ok(o) => o,
    | Err(msg) => {
      eprintln!("{msg}");
      return ExitCode::from(2);
    },
  };
  match execute_check_inner(&opts) {
    | Ok(true) => ExitCode::SUCCESS,
    | Ok(false) => ExitCode::FAILURE,
    | Err(err) => {
      eprintln!("lean-check: {err}");
      ExitCode::from(2)
    },
  }
}

fn execute_check_inner(opts: &CliOptions) -> Res<bool> {
  let root = resolve_repo_root(opts.root.as_deref())?;
  let all_targets = load_targets(&root)?;
  let requested = resolve_requested(&all_targets, &opts.targets)?;

  let mut ok = true;
  if !opts.skip_static_lint {
    let own_files = target_own_files(&root, &all_targets, &requested)?;
    if run_static_lint(&own_files)? > 0 {
      ok = false;
    }
  }

  let store = resolve_local_store(
    opts.store.as_deref(),
    env::var_os("FRAKTOR_LEAN_LAYER1_STORE").as_deref(),
    env::var_os("HOME").or_else(|| env::var_os("USERPROFILE")).as_deref(),
  )
  .map_err(|e| format!("failed to resolve Layer 1 store: {e}"))?;
  let probe = probe_store(&root, &store);
  if probe.decision != Decision::Use {
    eprintln!("lean-check: {}", format_missing_layer1_hint(&store, &probe));
    return Ok(false);
  }
  if !run_layer1_check(&root, &all_targets, &requested, &probe.dir, opts)? {
    ok = false;
  }
  Ok(ok)
}

pub(crate) fn execute_seed_layer1(args: &[String]) -> ExitCode {
  const USAGE: &str =
    "usage: xtask lean-seed-layer1 [--root DIR] [--store DIR] [--aeneas-dir DIR] [--toolchain-prefix DIR] [--dry-run]";
  let mut root_arg = None;
  let mut store_arg = None;
  let mut aeneas_dir = None;
  let mut toolchain_prefix = None;
  let mut dry_run = false;
  let mut i = 0;
  while i < args.len() {
    match args[i].as_str() {
      | "--root" => {
        i += 1;
        let Some(v) = args.get(i) else {
          eprintln!("--root requires <dir>\n{USAGE}");
          return ExitCode::from(2);
        };
        root_arg = Some(PathBuf::from(v));
      },
      | "--store" => {
        i += 1;
        let Some(v) = args.get(i) else {
          eprintln!("--store requires <dir>\n{USAGE}");
          return ExitCode::from(2);
        };
        store_arg = Some(PathBuf::from(v));
      },
      | "--aeneas-dir" => {
        i += 1;
        let Some(v) = args.get(i) else {
          eprintln!("--aeneas-dir requires <dir>\n{USAGE}");
          return ExitCode::from(2);
        };
        aeneas_dir = Some(PathBuf::from(v));
      },
      | "--toolchain-prefix" => {
        i += 1;
        let Some(v) = args.get(i) else {
          eprintln!("--toolchain-prefix requires <dir>\n{USAGE}");
          return ExitCode::from(2);
        };
        toolchain_prefix = Some(PathBuf::from(v));
      },
      | "--dry-run" => dry_run = true,
      | "-h" | "--help" => {
        eprintln!("{USAGE}");
        return ExitCode::from(2);
      },
      | other => {
        eprintln!("unknown argument `{other}`\n{USAGE}");
        return ExitCode::from(2);
      },
    }
    i += 1;
  }

  let res = (|| -> Res<()> {
    let root = resolve_repo_root(root_arg.as_deref())?;
    let store = resolve_local_store(
      store_arg.as_deref(),
      env::var_os("FRAKTOR_LEAN_LAYER1_STORE").as_deref(),
      env::var_os("HOME").or_else(|| env::var_os("USERPROFILE")).as_deref(),
    )
    .map_err(|e| format!("failed to resolve Layer 1 store: {e}"))?;
    run_seed(&SeedArgs { root, store, aeneas_dir, toolchain_prefix, dry_run })
  })();
  match res {
    | Ok(()) => ExitCode::SUCCESS,
    | Err(err) => {
      eprintln!("lean-seed-layer1: {err}");
      ExitCode::FAILURE
    },
  }
}
