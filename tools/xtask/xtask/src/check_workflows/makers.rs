// SPDX-License-Identifier: Apache-2.0
use std::{env, fs};

use serde_json::Value as Json;
use toml::{Table, Value};
use workflows_domain::makers::{exact_tasks, fixed_call, makefile_fault, MakefileFault};

use super::{digest, Check};

const DOWNLOAD: &str = "ci-check-workflows-download";
const NEEDS: &str = "ci-check-workflows-needs";
const GATES: &str = "ci-check-workflows-if-needed";
const TASKS: &[(&str, &[&str])] = &[
  (DOWNLOAD, &[
    "run",
    "--locked",
    "--manifest-path",
    "tools/xtask/Cargo.toml",
    "-p",
    "xtask",
    "--",
    "check-workflows",
    "--download",
  ]),
  (NEEDS, &[
    "run",
    "--locked",
    "-j2",
    "--manifest-path",
    "tools/xtask/Cargo.toml",
    "-p",
    "xtask",
    "--",
    "check-workflows",
    "--needs",
  ]),
  (GATES, &[
    "run",
    "--locked",
    "-j2",
    "--manifest-path",
    "tools/xtask/Cargo.toml",
    "-p",
    "xtask",
    "--",
    "check-workflows",
    "--if-needed",
    "--gates",
    "${CHECK_GATES}",
  ]),
  ("ci-cargo-mutants-baseline", &[
    "run",
    "--locked",
    "--manifest-path",
    "tools/xtask/Cargo.toml",
    "-p",
    "xtask",
    "--",
    "cargo-mutants",
    "baseline",
  ]),
  ("ci-cargo-mutants-plan", &[
    "run",
    "--locked",
    "--manifest-path",
    "tools/xtask/Cargo.toml",
    "-p",
    "xtask",
    "--",
    "cargo-mutants",
    "plan",
  ]),
  ("ci-cargo-mutants-shard", &[
    "run",
    "--locked",
    "--manifest-path",
    "tools/xtask/Cargo.toml",
    "-p",
    "xtask",
    "--",
    "cargo-mutants",
    "shard",
  ]),
  ("ci-cargo-mutants-aggregate", &[
    "run",
    "--locked",
    "--manifest-path",
    "tools/xtask/Cargo.toml",
    "-p",
    "xtask",
    "--",
    "cargo-mutants",
    "aggregate",
  ]),
];
const INSTALLER: &str = ".github/actions/cargo-make/action.yml";
const INSTALLER_DIGEST: &str = "631a2298f06a2006166f43ef615f19fedb3e80a738b230e05ed2afb0e2b3a91a";

pub(super) fn invocation(args: &[String]) -> Check {
  let Ok(task) = env::var("CARGO_MAKE_TASK") else { return Ok(()) };
  if !task.starts_with("ci-check-workflows-") {
    return Ok(());
  }
  let bound = match (task.as_str(), args) {
    | (DOWNLOAD, [mode]) => mode == "--download",
    | (NEEDS, [mode]) => mode == "--needs",
    | (GATES, [mode, option, list]) => {
      mode == "--if-needed" && option == "--gates" && env::var("CHECK_GATES").as_ref() == Ok(list)
    },
    | _ => false,
  };
  let extra = env::var_os("CARGO_MAKE_TASK_ARGS").is_some_and(|value| !value.is_empty());
  if !fixed_call(extra, bound) {
    return Err(format!("{task}: expected fixed arguments and the declared input").into());
  }
  Ok(())
}

fn makefile() -> Check {
  let file: Table = toml::from_str(&fs::read_to_string("Makefile.toml")?)?;
  let tasks = file.get("tasks").and_then(Value::as_table).ok_or("Makefile.toml: missing tasks")?;
  let extra = tasks.keys().any(|key| !TASKS.iter().any(|(name, _)| name == key));
  if !exact_tasks(tasks.contains_key(DOWNLOAD), tasks.contains_key(NEEDS), tasks.contains_key(GATES), extra)
    || !TASKS.iter().all(|(name, _)| tasks.contains_key(*name))
  {
    return Err("Makefile.toml: expected exactly the reviewed tasks".into());
  }
  let config = file.get("config").and_then(Value::as_table).ok_or("Makefile.toml: missing config")?;
  let flag = |key| config.get(key).and_then(Value::as_bool);
  let fields = file.len() == 2
    && config.keys().all(|key| {
      matches!(
        key.as_str(),
        "skip_core_tasks" | "default_to_workspace" | "skip_git_env_info" | "skip_rust_env_info" | "skip_crate_env_info"
      )
    })
    && ["skip_git_env_info", "skip_rust_env_info", "skip_crate_env_info"]
      .into_iter()
      .all(|key| flag(key) == Some(true));
  for &(name, expected) in TASKS {
    let task =
      tasks.get(name).and_then(Value::as_table).ok_or_else(|| format!("Makefile.toml: expected a table for {name}"))?;
    let plain = task.keys().all(|key| matches!(key.as_str(), "command" | "args"));
    let cargo = task.get("command").and_then(Value::as_str) == Some("cargo");
    let args = task
      .get("args")
      .and_then(Value::as_array)
      .is_some_and(|args| args.iter().map(Value::as_str).eq(expected.iter().copied().map(Some)));
    let reason = match makefile_fault(
      fields && plain,
      flag("skip_core_tasks") == Some(true),
      flag("default_to_workspace") == Some(false),
      cargo,
      args,
    ) {
      | None => continue,
      | Some(MakefileFault::Fields) => "expected only the reviewed config and task fields".to_owned(),
      | Some(MakefileFault::CoreTasks) => "set skip_core_tasks = true".to_owned(),
      | Some(MakefileFault::Workspace) => "set default_to_workspace = false".to_owned(),
      | Some(MakefileFault::Command) => format!("{name} must run cargo"),
      | Some(MakefileFault::Arguments) => format!("{name} must keep the reviewed ordered cargo arguments"),
    };
    return Err(format!("Makefile.toml: {reason}").into());
  }
  Ok(())
}

pub(super) fn validate(ci: &Json) -> Check {
  makefile()?;
  let installer = pr_signal_yaml::parse(&fs::read(INSTALLER)?)?;
  if digest(&installer) != INSTALLER_DIGEST {
    return Err(format!("{INSTALLER}: expected the reviewed makers installer").into());
  }
  for name in ["check-tests", "check", "fast-gates", "docs-check"] {
    let job = &ci["jobs"][name];
    if !ci["defaults"]["run"].is_null() || !job["defaults"]["run"].is_null() {
      return Err(format!("ci.yml: {name} must run makers from the repository root with the default shell").into());
    }
    if job.get("continue-on-error").is_some() {
      return Err(format!("ci.yml: {name} must propagate failures").into());
    }
  }
  Ok(())
}

pub(super) fn gate_calls(script: &str) -> Check {
  let lines = script
    .lines()
    .map(str::trim)
    .filter(|line| !line.starts_with('#') && (line.contains("CHECK_GATES") || line.contains("check-workflows")));
  if !lines.eq([
    r#"export CHECK_GATES="$gates""#,
    "makers ci-check-workflows-if-needed",
    r#"queue_task "workflows" "xtask check-workflows" makers ci-check-workflows-if-needed"#,
  ]) {
    return Err("check_fast_gates.sh: expected the selected gates and both fixed makers invocations".into());
  }
  Ok(())
}
