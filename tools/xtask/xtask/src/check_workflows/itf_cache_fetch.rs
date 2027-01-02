// SPDX-License-Identifier: Apache-2.0
//! Reads .github/actions/itf-cache-fetch and the workflows (#4112) for
//! `workflows_domain::itf_cache_fetch`, which decides what the action may do with the secrets of
//! the bucket and which jobs fetch the traces before they read one.
use std::{collections::BTreeMap, error::Error, fs};

use serde_json::{json, Map, Value};
use workflows_domain::itf_cache_fetch::{
  fetch_action_fault, fetch_call_step, fetch_wiring_fault, trace_job_fault, CallSecrets, FetchAction,
  FetchActionFault, FetchCall, FetchCommand, FetchStep, FetchWiring, FetchWiringFault, InputUse, MaskForms, TraceJob,
  TraceJobFault, TraceRunner, TraceStep,
};

use super::Check;

const FILE: &str = ".github/actions/itf-cache-fetch/action.yml";
const ACTION: &str = "./.github/actions/itf-cache-fetch";
/// Part of every `uses` that names the action, also of one that takes it from another ref.
const ANY_ACTION: &str = ".github/actions/itf-cache-fetch";
const SECRET_PREFIX: &str = "ITF_CACHE_S3_";
/// The workflow that fills the bucket. `itf_cache_publish` judges it.
const PUBLISHER: &str = "itf-cache-publish.yml";
const CI: &str = "ci.yml";
const CALLER: &str = "main-pr-ci.yml";
const BUILD: &str = "cargo build --locked --manifest-path tools/xtask/Cargo.toml -p xtask --bin xtask";
const FETCH: &str = r#"tools/xtask/target/debug/xtask itf-cache fetch --defer-missing "$GITHUB_OUTPUT""#;
const GENERATE: &str = "tools/xtask/target/debug/xtask itf-cache fetch --offline --generate-missing";
/// The condition of every step that generates. Without the output it holds, and the last step fails
/// unless the cache is complete.
const WHEN_MISSING: &str = "steps.fetch.outputs.missing != '0'";
/// Each input of the action, the secret that a job passes to it, and the variable that `xtask`
/// reads.
const INPUTS: [(&str, &str); 3] = [
  ("endpoint", "ITF_CACHE_S3_ENDPOINT"),
  ("access-key-id", "ITF_CACHE_S3_ACCESS_KEY_ID"),
  ("secret-access-key", "ITF_CACHE_S3_SECRET_ACCESS_KEY"),
];

/// The steps that install Quint, without their names and conditions. The evaluator gets the token
/// of the run, which can only read, and no input of the action (#4205).
fn install_steps() -> [Value; 3] {
  [
    json!({
      "uses": "actions/setup-node@49933ea5288caeca8642d1e84afbd3f7d6820020",
      "with": { "node-version": "22" },
    }),
    json!({ "shell": "bash", "working-directory": "${{ github.workspace }}", "run": "npm ci" }),
    json!({ "uses": "./.github/actions/quint-evaluator", "with": { "token": "${{ github.token }}" } }),
  ]
}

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
    | GENERATE => FetchCommand::Generate,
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
    keys.keys().all(|key| matches!(key.as_str(), "name" | "id" | "shell" | "working-directory" | "env" | "run" | "if"))
  });
  let reviewed_place = step["shell"] == "bash"
    && step.get("working-directory").is_none_or(|directory| directory == "${{ github.workspace }}");
  FetchStep {
    command,
    reads: reads_of(step, command),
    masks: masks_of(run),
    other_condition: if command == FetchCommand::Generate {
      step["if"] != WHEN_MISSING
    } else {
      step.get("if").is_some()
    },
    // The fetch writes the number of missing traces alone, under the id that `WHEN_MISSING` names.
    writes_github_env: if command == FetchCommand::Fetch {
      step["id"] != "fetch"
    } else {
      run.contains("GITHUB_ENV") || run.contains("GITHUB_OUTPUT")
    },
    ignores_failure: step.get("continue-on-error").is_some(),
    unknown_key: !reviewed_keys || !reviewed_place,
  }
}

/// The steps that install Quint as one step, if they are the reviewed ones. What a change adds to
/// them, a condition, a variable, or an ignored failure, is a fact of its own.
fn install_of(steps: &[Value]) -> Option<FetchStep> {
  let reviewed = install_steps();
  let is_reviewed = |(step, reviewed): (&Value, &Value)| {
    let mut rest = step.as_object().cloned().unwrap_or_default();
    for key in ["name", "if", "env", "continue-on-error"] {
      rest.remove(key);
    }
    Value::Object(rest) == *reviewed
  };
  if steps.len() != reviewed.len() || !steps.iter().zip(&reviewed).all(is_reviewed) {
    return None;
  }
  let mut reads = InputUse { endpoint: false, key_id: false, secret_key: false, other: false };
  for step in steps {
    let found = reads_of(&json!({ "env": step["env"], "name": step["name"] }), FetchCommand::Install);
    reads.endpoint |= found.endpoint;
    reads.key_id |= found.key_id;
    reads.secret_key |= found.secret_key;
    reads.other |= found.other;
  }
  Some(FetchStep {
    command: FetchCommand::Install,
    reads,
    masks: masks_of(""),
    other_condition: steps.iter().any(|step| step["if"] != WHEN_MISSING),
    writes_github_env: false,
    ignores_failure: steps.iter().any(|step| step.get("continue-on-error").is_some()),
    unknown_key: false,
  })
}

fn action_steps(steps: &[Value]) -> Vec<FetchStep> {
  let (mut found, mut rest) = (Vec::new(), steps);
  while let Some((step, others)) = rest.split_first() {
    let installs = rest.split_at_checked(3).and_then(|(three, after)| Some((install_of(three)?, after)));
    let (step, after) = installs.unwrap_or_else(|| (step_of(step), others));
    found.push(step);
    rest = after;
  }
  found
}

/// The call without an input, which asks the public mirror alone.
pub(super) fn mirror_call() -> Map<String, Value> {
  Map::from_iter([("uses".to_owned(), json!(ACTION))])
}

/// The address and the read-only keys, each under the name of its input. The routing table sends some
/// runs to a runner of GitHub, a manual one even with secrets, so each expression asks for the runner
/// that the job really got and is empty on one of GitHub (#4205).
fn bucket_inputs() -> Value {
  let on_own_runner =
    |secret: &str| json!(format!("${{{{ runner.environment == 'self-hosted' && secrets.{secret} || '' }}}}"));
  Value::Object(INPUTS.iter().map(|(input, secret)| ((*input).to_owned(), on_own_runner(secret))).collect())
}

/// A step without its name.
pub(super) fn unnamed(step: &Value) -> Map<String, Value> {
  let mut step = step.as_object().cloned().unwrap_or_default();
  step.remove("name");
  step
}

/// A label of a runner of GitHub names no self-hosted one, and the routed expression does.
fn runner_of(job: &Value) -> TraceRunner {
  if job["runs-on"].to_string().contains("self-hosted") {
    TraceRunner::Routed
  } else {
    TraceRunner::GitHub
  }
}

fn call_of(job: TraceJob, step: &Value) -> FetchCall {
  FetchCall {
    secrets:         match step.get("with") {
      | None => CallSecrets::Nothing,
      | Some(with) if *with == bucket_inputs() => CallSecrets::ReadOnly,
      | Some(_) => CallSecrets::Other,
    },
    other_condition: step.get("if") != job.fetch_condition().map(Value::from).as_ref(),
    unknown_key:     unnamed(step).keys().any(|key| !matches!(key.as_str(), "uses" | "with" | "if")),
  }
}

fn names_the_action(step: &Value) -> bool {
  step["uses"].as_str().is_some_and(|uses| uses.contains(ANY_ACTION))
}

fn trace_step_of(job: TraceJob, runner: TraceRunner, step: &Value) -> TraceStep {
  if step["uses"] == ACTION {
    return fetch_call_step(runner, call_of(job, step));
  }
  if names_the_action(step) {
    return TraceStep::ChangedFetch;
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

/// A job that uses the bucket or the action beside the calls that `trace_job_fault` judges.
fn uses_the_bucket(workflow: &str, name: &str, job: &Value) -> bool {
  let mut rest = job.clone();
  if TraceJob::ALL.iter().any(|known| known.workflow() == workflow && known.id() == name) {
    if let Some(steps) = rest["steps"].as_array_mut() {
      steps.retain(|step| !names_the_action(step));
    }
  }
  let text = rest.to_string();
  text.contains(SECRET_PREFIX) || text.contains(ANY_ACTION)
}

/// Whether a workflow uses the bucket in another place than a reviewed one. The caller passes the
/// secrets to `ci.yml` in its job `ci`, which `passed_secrets` judges.
fn has_other_user(workflow: &str, doc: &Value) -> bool {
  doc["env"].to_string().contains(SECRET_PREFIX)
    || doc["jobs"].as_object().into_iter().flatten().any(|(name, job)| {
      (workflow != CALLER || name != "ci") && uses_the_bucket(workflow, name, job)
    })
}

fn wiring_of(workflows: &BTreeMap<String, Value>) -> FetchWiring {
  let declared = &workflows[CI]["on"]["workflow_call"]["secrets"];
  let passed = &workflows[CALLER]["jobs"]["ci"]["secrets"];
  FetchWiring {
    names_write_key:  workflows.values().any(|workflow| workflow.to_string().contains("ITF_CACHE_S3_RW_")),
    other_user:       workflows.iter().any(|(name, workflow)| has_other_user(name, workflow)),
    optional_secrets: INPUTS.iter().all(|(_, secret)| declared[*secret]["required"] == false),
    passed_secrets:   INPUTS.iter().all(|(_, secret)| passed[*secret] == format!("${{{{ secrets.{secret} }}}}")),
  }
}

/// Every workflow but the publishing one.
fn workflows() -> Result<BTreeMap<String, Value>, Box<dyn Error>> {
  let mut found = BTreeMap::new();
  for entry in fs::read_dir(".github/workflows")? {
    let path = entry?.path();
    let name = path.file_name().and_then(|name| name.to_str()).ok_or("workflow name")?;
    if name != PUBLISHER && matches!(path.extension().and_then(|end| end.to_str()), Some("yaml" | "yml")) {
      let doc = pr_signal_yaml::parse(&fs::read(&path)?).map_err(|err| format!("{name}: {err}"))?;
      found.insert(name.to_owned(), doc);
    }
  }
  Ok(found)
}

fn explain_action(fault: FetchActionFault) -> &'static str {
  match fault {
    | FetchActionFault::Inputs => "its inputs must be the address and the two read-only keys, each empty by default",
    | FetchActionFault::Credentials => {
      "a step may read only what it needs, and the address must be masked before a step gets a secret"
    },
    | FetchActionFault::Mask => "it must mask the address, its authority, and its host, also in lower case",
    | FetchActionFault::Steps => {
      "it must build xtask, mask the address, and run `xtask itf-cache fetch` in every run, and then install Quint and \
       generate only what is missing"
    },
    | FetchActionFault::UnsafeStep => "no step may write GITHUB_ENV, continue on an error, or have another key",
  }
}

fn explain_job(fault: TraceJobFault) -> &'static str {
  match fault {
    | TraceJobFault::ChangedFetch => {
      "it must call itf-cache-fetch with the three read-only secrets and nothing else, and on a runner of GitHub \
       without any"
    },
    | TraceJobFault::ReadBeforeFetch => "it must call itf-cache-fetch before its first test",
    | TraceJobFault::NoRead => "its command that reads the traces changed (TraceJob::reading_command)",
  }
}

fn explain_wiring(fault: FetchWiringFault) -> &'static str {
  match fault {
    | FetchWiringFault::WriteKey => "only itf-cache-publish.yml may name a write key of the ITF trace bucket",
    | FetchWiringFault::OtherUser => "only the call of itf-cache-fetch in a job of TraceJob may use the ITF trace bucket",
    | FetchWiringFault::OptionalSecrets => {
      "ci.yml: workflow_call must declare the three ITF_CACHE_S3_* secrets with required: false"
    },
    | FetchWiringFault::PassedSecrets => "main-pr-ci.yml: job ci must pass the three ITF_CACHE_S3_* secrets",
  }
}

pub(super) fn check() -> Check {
  let action: Value = pr_signal_yaml::parse(&fs::read(FILE).map_err(|err| format!("{FILE}: {err}"))?)?;
  let steps = action_steps(steps_of(&action["runs"]));
  let facts = FetchAction { reviewed_inputs: reviewed_inputs(&action), steps: &steps };
  if let Some(fault) = fetch_action_fault(facts) {
    return Err(format!("{FILE}: {} (#4112)", explain_action(fault)).into());
  }
  let workflows = workflows()?;
  for job in TraceJob::ALL {
    let doc = workflows.get(job.workflow()).ok_or_else(|| format!("missing {}", job.workflow()))?;
    let doc = &doc["jobs"][job.id()];
    let steps: Vec<_> = steps_of(doc).iter().map(|step| trace_step_of(job, runner_of(doc), step)).collect();
    if let Some(fault) = trace_job_fault(&steps) {
      return Err(format!("{}: {}: {} (#4112)", job.workflow(), job.id(), explain_job(fault)).into());
    }
  }
  match fetch_wiring_fault(wiring_of(&workflows)) {
    | Some(fault) => Err(format!("{} (#4112)", explain_wiring(fault)).into()),
    | None => Ok(()),
  }
}
