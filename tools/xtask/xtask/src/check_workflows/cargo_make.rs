// SPDX-License-Identifier: Apache-2.0
use std::{collections::BTreeMap, env, fs};

use serde_json::{json, Value as Json};
use toml::{Table, Value};
use workflows_domain::cargo_make::{
  exact_tasks, fixed_call, makefile_fault, MakefileFault, DOWNLOAD, GATES, NEEDS, STEPS, TASKS,
};

use super::{digest, Check};

const INSTALLER: &str = ".github/actions/cargo-make/action.yml";
const INSTALLER_DIGEST: &str = "631a2298f06a2006166f43ef615f19fedb3e80a738b230e05ed2afb0e2b3a91a";
const ACTION: &str = "./.github/actions/cargo-make";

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

fn config_ok(config: Option<&Table>) -> bool {
  config.is_some_and(|config| {
    config.keys().all(|key| {
      matches!(
        key.as_str(),
        "skip_core_tasks" | "default_to_workspace" | "skip_git_env_info" | "skip_rust_env_info" | "skip_crate_env_info"
      )
    }) && ["skip_git_env_info", "skip_rust_env_info", "skip_crate_env_info"]
      .into_iter()
      .all(|key| config.get(key).and_then(Value::as_bool) == Some(true))
  })
}

fn makefile() -> Check {
  let file: Table = toml::from_str(&fs::read_to_string("Makefile.toml")?)?;
  let tasks = file.get("tasks").and_then(Value::as_table).ok_or("Makefile.toml: missing tasks")?;
  let extra = tasks.keys().any(|key| !TASKS.iter().any(|task| task.name == key));
  if !exact_tasks(tasks.contains_key(DOWNLOAD), tasks.contains_key(NEEDS), tasks.contains_key(GATES), extra)
    || !TASKS.iter().all(|task| tasks.contains_key(task.name))
  {
    return Err("Makefile.toml: expected exactly the reviewed tasks".into());
  }
  let config = file.get("config").and_then(Value::as_table);
  let flag = |key| config.and_then(|config| config.get(key)).and_then(Value::as_bool);
  for expected in TASKS {
    let task = tasks.get(expected.name).and_then(Value::as_table);
    let fields = file.len() == 2
      && config_ok(config)
      && task.is_some_and(|task| task.keys().all(|key| matches!(key.as_str(), "command" | "args")));
    let cargo = task.and_then(|task| task.get("command")).and_then(Value::as_str) == Some("cargo");
    let args = task
      .and_then(|task| task.get("args"))
      .and_then(Value::as_array)
      .is_some_and(|args| args.iter().map(Value::as_str).eq(expected.args.iter().copied().map(Some)));
    let reason = match makefile_fault(
      fields,
      flag("skip_core_tasks") == Some(true),
      flag("default_to_workspace") == Some(false),
      cargo,
      args,
    ) {
      | None => continue,
      | Some(MakefileFault::Fields) => "expected only the reviewed config and task fields".to_owned(),
      | Some(MakefileFault::CoreTasks) => "set skip_core_tasks = true".to_owned(),
      | Some(MakefileFault::Workspace) => "set default_to_workspace = false".to_owned(),
      | Some(MakefileFault::Command) => format!("{} must run cargo", expected.name),
      | Some(MakefileFault::Arguments) => {
        format!("{} must keep the reviewed ordered cargo arguments", expected.name)
      },
    };
    return Err(format!("Makefile.toml: {reason}").into());
  }
  Ok(())
}

fn installs_makers(workflow: &str, doc: &Json, job_name: &str, step_name: &str) -> Check {
  let job = &doc["jobs"][job_name];
  if !doc["defaults"]["run"].is_null() || !job["defaults"]["run"].is_null() {
    let reason = if workflow == "ci.yml" && job_name == "check-tests" {
      "ci.yml: check-tests must run makers from the repository root with the default shell".to_owned()
    } else {
      format!("{workflow}: {job_name} must run cargo-make tasks from the repository root with the default shell")
    };
    return Err(reason.into());
  }
  let steps = job["steps"].as_array().ok_or_else(|| format!("missing step {step_name}"))?;
  let converted = STEPS
    .iter()
    .filter(|step| step.workflow == workflow && step.job == job_name)
    .map(|step| step.name)
    .collect::<Vec<_>>();
  let first = steps
    .iter()
    .position(|step| step["name"].as_str().is_some_and(|name| converted.contains(&name)))
    .ok_or_else(|| format!("missing step {step_name}"))?;
  let action = json!({"uses": ACTION});
  let installs = steps.iter().enumerate().filter(|(_, step)| **step == action).collect::<Vec<_>>();
  if installs.len() != 1 || installs[0].0 >= first {
    return Err(format!("{workflow}: {job_name} must run one bare uses: {ACTION} before its first makers step").into());
  }
  Ok(())
}

fn converted_steps() -> Check {
  let mut docs: BTreeMap<String, Json> = BTreeMap::new();
  for expected in STEPS {
    if !docs.contains_key(expected.workflow) {
      let path = format!(".github/workflows/{}", expected.workflow);
      let doc = pr_signal_yaml::parse(&fs::read(&path)?)?;
      docs.insert(expected.workflow.to_owned(), doc);
    }
    let doc = &docs[expected.workflow];
    let job = &doc["jobs"][expected.job];
    if job.is_null() {
      return Err(format!("{}: missing job {}", expected.workflow, expected.job).into());
    }
    installs_makers(expected.workflow, doc, expected.job, expected.name)?;
    let steps = job["steps"].as_array().ok_or("missing steps")?;
    let found: Vec<_> = steps.iter().filter(|step| step["name"] == expected.name).collect();
    let [actual] = found.as_slice() else {
      return Err(format!("expected reviewed step: {}", expected.name).into());
    };
    if digest(actual) != expected.digest || actual["run"] != format!("makers {}", expected.task) {
      return Err(format!("expected reviewed step: {}", expected.name).into());
    }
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
  if !ci["jobs"]["check-tests"].is_null() {
    installs_makers("ci.yml", ci, "check-tests", "Download nextest archive")?;
  }
  for name in ["check-tests-workspace", "merge-group-tests"] {
    let job = &ci["jobs"][name];
    if job.is_null() {
      continue;
    }
    let steps = job["steps"].as_array().ok_or("missing steps")?;
    let found: Vec<_> = steps.iter().filter(|step| step["name"] == "Download nextest archive").collect();
    let [actual] = found.as_slice() else {
      return Err("expected reviewed step: Download nextest archive".into());
    };
    if actual["run"] != format!("makers {DOWNLOAD}")
      || actual["env"] != json!({"CARGO_MAKE_DISABLE_UPDATE_CHECK": "true"})
      || actual.get("continue-on-error").is_some()
      || actual.as_object().is_some_and(|m| m.len() != 3)
    {
      return Err("expected reviewed step: Download nextest archive".into());
    }
  }
  converted_steps()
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
