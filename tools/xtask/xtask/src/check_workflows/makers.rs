// SPDX-License-Identifier: Apache-2.0
use std::fs;

use serde_json::Value as Json;
use toml::{Table, Value};
use workflows_domain::makers::{makefile_fault, MakefileFault};

use super::{digest, Check};

const TASK: &str = "ci-check-workflows-download";
const ARGS: &[&str] = &[
  "run",
  "--locked",
  "--manifest-path",
  "tools/xtask/Cargo.toml",
  "-p",
  "xtask",
  "--",
  "check-workflows",
  "--download",
];
const INSTALLER: &str = ".github/actions/cargo-make/action.yml";
const INSTALLER_DIGEST: &str = "631a2298f06a2006166f43ef615f19fedb3e80a738b230e05ed2afb0e2b3a91a";

fn makefile() -> Check {
  let file: Table = toml::from_str(&fs::read_to_string("Makefile.toml")?)?;
  let config = file.get("config").and_then(Value::as_table);
  let task = file
    .get("tasks")
    .and_then(Value::as_table)
    .filter(|tasks| tasks.len() == 1)
    .and_then(|tasks| tasks.get(TASK))
    .and_then(Value::as_table);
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
    && task.is_some_and(|task| task.keys().all(|key| matches!(key.as_str(), "command" | "args")));
  let flag = |key| config.and_then(|config| config.get(key)).and_then(Value::as_bool);
  let cargo = task.and_then(|task| task.get("command")).and_then(Value::as_str) == Some("cargo");
  let args = task
    .and_then(|task| task.get("args"))
    .and_then(Value::as_array)
    .is_some_and(|args| args.iter().map(Value::as_str).eq(ARGS.iter().copied().map(Some)));
  let reason = match makefile_fault(
    fields,
    flag("skip_core_tasks") == Some(true),
    flag("default_to_workspace") == Some(false),
    cargo,
    args,
  ) {
    | None => return Ok(()),
    | Some(MakefileFault::Fields) => "expected only the reviewed config and ci-check-workflows-download task",
    | Some(MakefileFault::CoreTasks) => "set skip_core_tasks = true",
    | Some(MakefileFault::Workspace) => "set default_to_workspace = false",
    | Some(MakefileFault::Command) => "ci-check-workflows-download must run cargo",
    | Some(MakefileFault::Arguments) => "ci-check-workflows-download must keep the reviewed ordered cargo arguments",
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
