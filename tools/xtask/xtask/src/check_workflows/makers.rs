// SPDX-License-Identifier: Apache-2.0
use std::fs;

use serde_json::Value as Json;
use toml::{Table, Value};
use workflows_domain::makers::{makefile_fault, MakefileFault};

use super::{digest, Check};

const XTASK: &[&str] =
  &["run", "--locked", "--manifest-path", "tools/xtask/Cargo.toml", "-p", "xtask", "--"];
const TASKS: &[(&str, &[&str])] = &[
  ("ci-check-workflows-download", &["check-workflows", "--download"]),
  ("ci-cargo-mutants-baseline", &["cargo-mutants", "baseline"]),
  ("ci-cargo-mutants-plan", &["cargo-mutants", "plan"]),
  ("ci-cargo-mutants-shard", &["cargo-mutants", "shard"]),
  ("ci-cargo-mutants-aggregate", &["cargo-mutants", "aggregate"]),
];
const INSTALLER: &str = ".github/actions/cargo-make/action.yml";
const INSTALLER_DIGEST: &str = "631a2298f06a2006166f43ef615f19fedb3e80a738b230e05ed2afb0e2b3a91a";

fn expected_args(tail: &[&str]) -> Vec<String> {
  XTASK.iter().chain(tail).map(|arg| (*arg).to_owned()).collect()
}

fn task_args(task: &Table, tail: &[&str]) -> bool {
  task.get("args").and_then(Value::as_array).is_some_and(|args| {
    let expected = expected_args(tail);
    args.len() == expected.len() && args.iter().zip(expected).all(|(arg, expected)| arg.as_str() == Some(expected.as_str()))
  })
}

fn makefile() -> Check {
  let file: Table = toml::from_str(&fs::read_to_string("Makefile.toml")?)?;
  let config = file.get("config").and_then(Value::as_table);
  let tasks = file.get("tasks").and_then(Value::as_table);
  let fields = file.len() == 2
    && config.is_some_and(|config| {
      config.keys().all(|key| {
        matches!(
          key.as_str(),
          "skip_core_tasks"
            | "default_to_workspace"
            | "skip_git_env_info"
            | "skip_rust_env_info"
            | "skip_crate_env_info"
        )
      }) && ["skip_git_env_info", "skip_rust_env_info", "skip_crate_env_info"]
        .into_iter()
        .all(|key| config.get(key).and_then(Value::as_bool) == Some(true))
    })
    && tasks.is_some_and(|tasks| {
      tasks.len() == TASKS.len()
        && TASKS.iter().all(|(name, _)| {
          tasks.get(*name).and_then(Value::as_table).is_some_and(|task| {
            task.keys().all(|key| matches!(key.as_str(), "command" | "args"))
          })
        })
    });
  let flag = |key| config.and_then(|config| config.get(key)).and_then(Value::as_bool);
  let task = |name: &str| tasks.and_then(|tasks| tasks.get(name)).and_then(Value::as_table);
  let cargo = TASKS
    .iter()
    .all(|(name, _)| task(name).and_then(|task| task.get("command")).and_then(Value::as_str) == Some("cargo"));
  let args = TASKS.iter().all(|(name, tail)| task(name).is_some_and(|task| task_args(task, tail)));
  let reason = match makefile_fault(
    fields,
    flag("skip_core_tasks") == Some(true),
    flag("default_to_workspace") == Some(false),
    cargo,
    args,
  ) {
    | None => return Ok(()),
    | Some(MakefileFault::Fields) => {
      return Err("Makefile.toml: expected only the reviewed config and ci-check-workflows-download and cargo-mutants tasks".into());
    },
    | Some(MakefileFault::CoreTasks) => "set skip_core_tasks = true",
    | Some(MakefileFault::Workspace) => "set default_to_workspace = false",
    | Some(MakefileFault::Command) => {
      let name = TASKS
        .iter()
        .map(|(name, _)| *name)
        .find(|name| task(name).and_then(|task| task.get("command")).and_then(Value::as_str) != Some("cargo"))
        .unwrap_or(TASKS[0].0);
      return Err(format!("Makefile.toml: {name} must run cargo").into());
    },
    | Some(MakefileFault::Arguments) => {
      let name = TASKS
        .iter()
        .find(|(name, tail)| !task(name).is_some_and(|task| task_args(task, tail)))
        .map_or(TASKS[0].0, |(name, _)| *name);
      return Err(format!("Makefile.toml: {name} must keep the reviewed ordered cargo arguments").into());
    },
  };
  Err(format!("Makefile.toml: {reason}").into())
}

pub(super) fn validate(ci: &Json) -> Check {
  makefile()?;
  let installer = pr_signal_yaml::parse(&fs::read(INSTALLER)?)?;
  if digest(&installer) != INSTALLER_DIGEST {
    return Err(format!("{INSTALLER}: expected the reviewed makers installer").into());
  }
  let job = &ci["jobs"]["check-tests"];
  if !ci["defaults"]["run"].is_null() || !job["defaults"]["run"].is_null() {
    return Err("ci.yml: check-tests must run makers from the repository root with the default shell".into());
  }
  Ok(())
}
