// SPDX-License-Identifier: Apache-2.0
//! Reads .github/actions/itf-cache-fetch, `ci.yml`, and its caller (#4112) for
//! `workflows_domain::itf_cache_fetch`, which decides what the action may do with the secrets of
//! the bucket and which jobs fetch the traces before they read one.
use std::fs;

use serde_json::{json, Map, Value};
use workflows_domain::itf_cache_fetch::{
  fetch_action_fault, fetch_wiring_fault, trace_job_fault, FetchAction, FetchActionFault, FetchCommand, FetchStep,
  FetchWiring, FetchWiringFault, InputUse, MaskForms, TraceJob, TraceJobFault, TraceStep,
};

use super::Check;

const FILE: &str = ".github/actions/itf-cache-fetch/action.yml";
const ACTION: &str = "./.github/actions/itf-cache-fetch";
const BUILD: &str = "cargo build --locked --manifest-path tools/xtask/Cargo.toml -p xtask --bin xtask";
const FETCH: &str = "tools/xtask/target/debug/xtask itf-cache fetch";
/// Each input of the action, the secret that a job passes to it, and the variable that `xtask`
/// reads.
const INPUTS: [(&str, &str); 3] = [
  ("endpoint", "ITF_CACHE_S3_ENDPOINT"),
  ("access-key-id", "ITF_CACHE_S3_ACCESS_KEY_ID"),
  ("secret-access-key", "ITF_CACHE_S3_SECRET_ACCESS_KEY"),
];

fn reviewed_inputs(action: &Value) -> bool {
  action["inputs"].as_object().is_some_and(|inputs| {
    inputs.len() == INPUTS.len()
      && INPUTS.iter().all(|(input, _)| {
        inputs.get(*input).is_some_and(|input| input["default"] == "" && input["required"].as_bool() != Some(true))
      })
  })
}

/// What the expressions of a step read. An entry of `env` counts as an input only under its
/// reviewed name, because `xtask` ignores a key under another one.
fn reads_of(step: &Value, command: FetchCommand) -> InputUse {
  let mut reads = InputUse { endpoint: false, key_id: false, secret_key: false, other: false };
  for (name, value) in step["env"].as_object().into_iter().flatten() {
    let found = INPUTS.iter().position(|(input, variable)| {
      let expected = if command == FetchCommand::Mask { "ENDPOINT" } else { variable };
      name == expected && *value == format!("${{{{ inputs.{input} }}}}")
    });
    *match found {
      | Some(0) => &mut reads.endpoint,
      | Some(1) => &mut reads.key_id,
      | Some(2) => &mut reads.secret_key,
      | _ => &mut reads.other,
    } = true;
  }
  let elsewhere = ["run", "shell", "if", "name", "with"].iter().any(|key| {
    let text = step[*key].to_string();
    text.contains("inputs.") || text.contains("secrets") || text.contains("github.token") || text.contains("env.")
  });
  reads.other |= elsewhere;
  reads
}

fn command_of(run: &str) -> FetchCommand {
  match run.trim() {
    | BUILD => FetchCommand::Build,
    | FETCH => FetchCommand::Fetch,
    | script if script.contains("::add-mask::") => FetchCommand::Mask,
    | _ => FetchCommand::Other,
  }
}

/// Reads the loop of the masking script. Its test in `scripts/workflow_triggers_test.py` runs it.
fn masks_of(run: &str) -> MaskForms {
  let lines: Vec<_> = run.lines().map(str::trim).collect();
  let printed =
    lines.iter().find_map(|line| line.strip_prefix(r"printf '::add-mask::%s\n' ")).unwrap_or_default();
  let has = |variable: &str| printed.split(' ').any(|word| word == format!("\"${variable}\""));
  MaskForms {
    url:        has("url"),
    authority:  has("authority") && lines.contains(&r#"authority="${url#*://}""#),
    host:       has("host") && lines.contains(&r#"host="$authority""#),
    lower_case: lines
      .contains(&r#"for url in "$ENDPOINT" "$(tr '[:upper:]' '[:lower:]' <<< "$ENDPOINT")"; do"#),
  }
}

fn step_of(step: &Value) -> FetchStep {
  let run = step["run"].as_str().unwrap_or_default();
  let command = command_of(run);
  let reviewed_keys = step.as_object().is_some_and(|keys| {
    keys.keys().all(|key| matches!(key.as_str(), "name" | "shell" | "working-directory" | "env" | "run" | "if"))
  });
  let reviewed_place = step["shell"] == "bash"
    && step.get("working-directory").is_none_or(|directory| directory == "${{ github.workspace }}");
  FetchStep {
    command,
    reads: reads_of(step, command),
    masks: masks_of(run),
    conditional: step.get("if").is_some(),
    writes_github_env: run.contains("GITHUB_ENV") || run.contains("GITHUB_OUTPUT"),
    ignores_failure: step.get("continue-on-error").is_some(),
    unknown_key: !reviewed_keys || !reviewed_place,
  }
}

/// The step with which every job calls the action.
fn reviewed_call() -> Map<String, Value> {
  let with = INPUTS.iter().map(|(input, secret)| ((*input).to_owned(), json!(format!("${{{{ secrets.{secret} }}}}"))));
  Map::from_iter([("uses".to_owned(), json!(ACTION)), ("with".to_owned(), Value::Object(with.collect()))])
}

fn trace_step_of(job: TraceJob, step: &Value) -> TraceStep {
  if step["uses"] == ACTION {
    let mut call = step.as_object().cloned().unwrap_or_default();
    call.remove("name");
    return if call == reviewed_call() { TraceStep::Fetch } else { TraceStep::ChangedFetch };
  }
  let run = step["run"].as_str().unwrap_or_default();
  if run.contains(job.reading_command()) {
    TraceStep::Read
  } else if run.contains("cargo test ") || run.contains("cargo nextest ") {
    TraceStep::Test
  } else {
    TraceStep::Other
  }
}

fn steps_of(value: &Value) -> &[Value] {
  value["steps"].as_array().map(Vec::as_slice).unwrap_or_default()
}

/// A job that names a secret of the bucket or the action. In a job of [`TraceJob`], only the steps
/// that call the action may.
fn uses_the_bucket(name: &str, job: &Value) -> bool {
  let mut rest = job.clone();
  if TraceJob::ALL.iter().any(|known| known.id() == name) {
    if let Some(steps) = rest["steps"].as_array_mut() {
      steps.retain(|step| step["uses"] != ACTION);
    }
  }
  let text = rest.to_string();
  text.contains("ITF_CACHE_S3_") || text.contains(ACTION)
}

fn wiring_of(ci: &Value, jobs: &Map<String, Value>, caller: &Value) -> FetchWiring {
  let declared = &ci["on"]["workflow_call"]["secrets"];
  let passed = &caller["jobs"]["ci"]["secrets"];
  let other_caller = caller["jobs"].as_object().is_some_and(|jobs| {
    jobs.iter().any(|(name, job)| name != "ci" && uses_the_bucket(name, job))
  });
  FetchWiring {
    names_write_key:  [ci, caller].iter().any(|workflow| workflow.to_string().contains("ITF_CACHE_S3_RW_")),
    other_user:       other_caller || jobs.iter().any(|(name, job)| uses_the_bucket(name, job)),
    optional_secrets: INPUTS.iter().all(|(_, secret)| declared[*secret]["required"] == false),
    passed_secrets:   INPUTS.iter().all(|(_, secret)| passed[*secret] == format!("${{{{ secrets.{secret} }}}}")),
  }
}

fn explain_action(fault: FetchActionFault) -> &'static str {
  match fault {
    | FetchActionFault::Inputs => "its inputs must be the address and the two read-only keys, each empty by default",
    | FetchActionFault::Credentials => {
      "a step may read only what it needs, and the address must be masked before a step gets a secret"
    },
    | FetchActionFault::Mask => "it must mask the address, its authority, and its host, also in lower case",
    | FetchActionFault::Steps => "it must build xtask, mask the address, and run `xtask itf-cache fetch` in every run",
    | FetchActionFault::UnsafeStep => "no step may write GITHUB_ENV, continue on an error, or have another key",
  }
}

fn explain_job(fault: TraceJobFault) -> &'static str {
  match fault {
    | TraceJobFault::ChangedFetch => "it must call itf-cache-fetch with the three read-only secrets and nothing else",
    | TraceJobFault::ReadBeforeFetch => "it must call itf-cache-fetch before its first test",
    | TraceJobFault::NoRead => "its command that reads the traces changed (TraceJob::reading_command)",
  }
}

fn explain_wiring(fault: FetchWiringFault) -> &'static str {
  match fault {
    | FetchWiringFault::WriteKey => "ci.yml and main-pr-ci.yml may not name a write key of the ITF trace bucket",
    | FetchWiringFault::OtherUser => "only the call of itf-cache-fetch in a job of TraceJob may use the ITF trace bucket",
    | FetchWiringFault::OptionalSecrets => {
      "ci.yml: workflow_call must declare the three ITF_CACHE_S3_* secrets with required: false"
    },
    | FetchWiringFault::PassedSecrets => "main-pr-ci.yml: job ci must pass the three ITF_CACHE_S3_* secrets",
  }
}

pub(super) fn check(ci: &Value, caller: &Value) -> Check {
  let action: Value = pr_signal_yaml::parse(&fs::read(FILE).map_err(|err| format!("{FILE}: {err}"))?)?;
  let steps: Vec<_> = steps_of(&action["runs"]).iter().map(step_of).collect();
  let facts = FetchAction { reviewed_inputs: reviewed_inputs(&action), steps: &steps };
  if let Some(fault) = fetch_action_fault(facts) {
    return Err(format!("{FILE}: {} (#4112)", explain_action(fault)).into());
  }
  let jobs = ci["jobs"].as_object().ok_or("missing jobs")?;
  for job in TraceJob::ALL {
    let steps: Vec<_> = steps_of(&ci["jobs"][job.id()]).iter().map(|step| trace_step_of(job, step)).collect();
    if let Some(fault) = trace_job_fault(&steps) {
      return Err(format!("ci.yml: {}: {} (#4112)", job.id(), explain_job(fault)).into());
    }
  }
  match fetch_wiring_fault(wiring_of(ci, jobs, caller)) {
    | Some(fault) => Err(format!("{} (#4112)", explain_wiring(fault)).into()),
    | None => Ok(()),
  }
}
