// SPDX-License-Identifier: Apache-2.0
use std::{collections::BTreeMap, error::Error, fs, path::Path};

use serde_json::{json, Value};
use workflows_domain::{
  classify_runner_label,
  contract::{CONTROL_PLANE, CONTROL_PLANE_TRIGGERS, LIGHT_RUNNER},
  evaluate_matrix_labels, is_github_hosted_allowed, route, rules, DispatchRunner, Draft, Event, HostedRunnerLabel,
  Hourly, Job, JobRunnerShape, Origin, Os, Phase, Run, Runner, When, ROUTED,
};

type Check = Result<(), Box<dyn Error>>;

const EVENT_NAMES: &[(&str, Event)] = &[
  ("pull_request", Event::PullRequest),
  ("merge_group", Event::MergeGroup),
  ("push", Event::Push),
  ("schedule", Event::Schedule),
  ("workflow_dispatch", Event::Dispatch),
];
const DRAFT_NAMES: &[(&str, Draft)] = &[("draft", Draft::Draft), ("ready", Draft::Ready)];
const ORIGIN_NAMES: &[(&str, Origin)] = &[("same-repository", Origin::SameRepository), ("fork", Origin::Fork)];
const PHASE_NAMES: &[(&str, Phase)] = &[("before-ready", Phase::BeforeReady), ("after-ready", Phase::AfterReady)];
const DISPATCH_NAMES: &[(&str, DispatchRunner)] =
  &[("ubuntu-latest", DispatchRunner::Hosted), ("fraktor", DispatchRunner::Pool)];
const OS_NAMES: &[(&str, Os)] = &[("linux", Os::Linux), ("macos", Os::Macos)];
const HOURLY_NAMES: &[(&str, Hourly)] = &[("none", Hourly::Absent), ("trusted", Hourly::Trusted)];
const JOB_NAMES: &[(&str, Job)] = &[
  ("entry", Job::Entry),
  ("gate", Job::Gate),
  ("fast-gates", Job::FastGates),
  ("heavy", Job::Heavy),
  ("quint", Job::Quint),
  ("host-link", Job::HostLink),
  ("quint-full", Job::QuintFull),
  ("lean-proofs", Job::LeanProofs),
  ("light", Job::Light),
  ("light-queue", Job::LightQueue),
];
const RUNNER_NAMES: &[(&str, Runner)] = &[
  ("ubuntu-latest", Runner::UbuntuLatest),
  ("ubuntu-24.04", Runner::Ubuntu2404),
  ("matrix.os", Runner::MatrixOs),
  ("fraktor-pr", Runner::PrPool),
  ("fraktor-mq", Runner::QueuePool),
  ("fraktor", Runner::SharedPool),
  ("fraktor-lean", Runner::LeanPool),
  ("fraktor-light", Runner::LightPool),
];

fn parse<T: Copy>(names: &[(&str, T)], key: &str, value: &str) -> Result<T, Box<dyn Error>> {
  names.iter().find(|(name, _)| *name == value).map(|(_, v)| *v).ok_or_else(|| format!("unknown {key} {value}").into())
}

fn name<T: Copy + PartialEq>(names: &[(&'static str, T)], value: T) -> &'static str {
  names.iter().find(|(_, v)| *v == value).map(|(name, _)| *name).unwrap_or("?")
}

fn terms(when: When) -> &'static [&'static str] {
  match when {
    | When::MacosRow => &["matrix.os != 'ubuntu-latest'"],
    | When::MergeGroup => &["github.event_name == 'merge_group'"],
    | When::Hourly => &[
      "(github.event_name == 'schedule' || github.event_name == 'workflow_dispatch' && inputs.hourly && github.ref == \
       'refs/heads/main' && github.triggering_actor == 'github-actions[bot]')",
    ],
    | When::PoolDispatch => &["github.event_name == 'workflow_dispatch'", "inputs.runner == 'fraktor'"],
    | When::NotPullRequest => &["github.event_name != 'pull_request'"],
    | When::ReadySameRepository => &[
      "github.event_name == 'pull_request'",
      "!github.event.pull_request.draft",
      "github.event.pull_request.head.repo.full_name == github.repository",
    ],
    | When::Otherwise => &[],
  }
}

fn label(runner: Runner) -> &'static str {
  match runner {
    | Runner::UbuntuLatest => "'ubuntu-latest'",
    | Runner::Ubuntu2404 => "'ubuntu-24.04'",
    | Runner::MatrixOs => "matrix.os",
    | Runner::PrPool => r#"fromJSON('["self-hosted", "linux", "fraktor", "fraktor-pr"]')"#,
    | Runner::QueuePool => r#"fromJSON('["self-hosted", "linux", "fraktor-mq"]')"#,
    | Runner::SharedPool => r#"fromJSON('["self-hosted", "linux", "fraktor"]')"#,
    | Runner::LeanPool => r#"fromJSON('["self-hosted", "linux", "fraktor-lean"]')"#,
    | Runner::LightPool => r#"fromJSON('["self-hosted", "linux", "X64", "fraktor-light"]')"#,
  }
}

/// The `runs-on` expression of `job`: one `||` line per rule and one `&&` line per condition term.
pub(crate) fn render(job: Job) -> String {
  if let [(When::Otherwise, runner)] = rules(job) {
    return label(*runner).trim_matches('\'').to_owned();
  }
  let mut text = String::from("${{ ");
  for (index, (when, runner)) in rules(job).iter().enumerate() {
    if index > 0 {
      text.push_str("\n  || ");
    }
    for term in terms(*when) {
      text.push_str(term);
      text.push_str("\n  && ");
    }
    text.push_str(label(*runner));
  }
  text.push_str(" }}");
  text
}

fn matrix_expression_key(expr: &str) -> Option<&str> {
  let inner = expr.trim().strip_prefix("${{")?.strip_suffix("}}")?.trim();
  let key = inner.strip_prefix("matrix.")?;
  if !key.is_empty() && key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-') {
    Some(key)
  } else {
    None
  }
}

fn classify_matrix_entry(value: &Value) -> HostedRunnerLabel {
  match value.as_str() {
    | Some(raw) if !raw.contains("${{") && !raw.contains("}}") => classify_runner_label(raw),
    | _ => HostedRunnerLabel::Other,
  }
}

/// Inspect a job's `runs-on`, `uses`, and `strategy.matrix` to classify its runner shape.
pub(crate) fn job_runner_shape(job: &Value) -> JobRunnerShape {
  let Some(runs_on) = job.get("runs-on") else {
    if job.get("uses").and_then(Value::as_str).is_some_and(|u| !u.trim().is_empty()) {
      return JobRunnerShape::ReusableWorkflow;
    }
    return JobRunnerShape::Unresolved;
  };
  let Some(raw) = runs_on.as_str() else {
    return JobRunnerShape::Unresolved;
  };
  if let Some(key) = matrix_expression_key(raw) {
    let Some(matrix) = job.get("strategy").and_then(|s| s.get("matrix")).and_then(Value::as_object) else {
      return JobRunnerShape::Unresolved;
    };
    let mut labels = Vec::new();
    let has_base = match matrix.get(key) {
      | Some(Value::Array(items)) => {
        for item in items {
          labels.push(classify_matrix_entry(item));
        }
        true
      },
      | Some(_) => return JobRunnerShape::Unresolved,
      | None => false,
    };
    match matrix.get("include") {
      | Some(Value::Array(entries)) => {
        for entry in entries {
          let Some(map) = entry.as_object() else {
            return JobRunnerShape::Unresolved;
          };
          if let Some(val) = map.get(key) {
            labels.push(classify_matrix_entry(val));
          } else if !has_base {
            labels.push(HostedRunnerLabel::Other);
          }
        }
      },
      | Some(_) => return JobRunnerShape::Unresolved,
      | None => (),
    }
    return evaluate_matrix_labels(&labels);
  }
  if raw.contains("${{") || raw.contains("}}") {
    return JobRunnerShape::Unresolved;
  }
  JobRunnerShape::Literal(classify_runner_label(raw))
}

/// Whether a job is guaranteed to run only on explicitly allowed GitHub-hosted runners
/// (`ubuntu-latest`, `ubuntu-24.04`, `windows-latest`, `macos-latest`, `macos-15`), or delegates via `uses:`.
pub(crate) fn job_uses_hosted_runner_only(job: &Value) -> bool {
  is_github_hosted_allowed(job_runner_shape(job))
}

/// Whether `id` of `file` is a control-plane job that asks for exactly the light pool (#3094).
pub(crate) fn is_control_plane(file: &str, id: &str, job: &Value) -> bool {
  CONTROL_PLANE.contains(&(file, id)) && job["runs-on"] == json!(LIGHT_RUNNER)
}

/// Whether `check` compares the runner of `id` with its reviewed one, so that a job of a workflow
/// without an `EVENTS` digest may leave GitHub's runners.
pub(crate) fn has_reviewed_runner(file: &str, id: &str, job: &Value) -> bool {
  is_control_plane(file, id, job) || ROUTED.iter().any(|(f, j, _)| *f == file && *j == id)
}

/// Each control-plane job takes the light pool, and only events that no pull request author
/// controls start its workflow, so a fork's code never reaches the pool through it (#3094).
fn control_plane() -> Check {
  for (file, id) in CONTROL_PLANE {
    let path = Path::new(".github/workflows").join(file);
    let doc: Value = pr_signal_yaml::parse(&fs::read(path)?)?;
    if !is_control_plane(file, id, &doc["jobs"][*id]) {
      return Err(format!("{file}: job {id} must run on {LIGHT_RUNNER:?} (#3094)").into());
    }
    let on = doc["on"].as_object().ok_or_else(|| format!("{file}: `on` must be a mapping (#3094)"))?;
    if let Some(event) = on.keys().find(|event| !CONTROL_PLANE_TRIGGERS.contains(&event.as_str())) {
      return Err(format!("{file}: {event} must not start a job on the fraktor-light pool (#3094)").into());
    }
  }
  Ok(())
}

/// Each routed job asks for its rendered route, and no other job of a workflow with routed jobs can
/// run outside the GitHub-hosted runner allowlist. The other contracted workflows are pinned by
/// their `EVENTS` digests, and `check-workflows` rejects any non-hosted job outside the contract.
pub(crate) fn check() -> Check {
  control_plane()?;
  let mut docs = BTreeMap::new();
  for (file, _, _) in ROUTED {
    let path = Path::new(".github/workflows").join(file);
    docs.insert(*file, pr_signal_yaml::parse::<Value>(&fs::read(path)?)?);
  }
  for (file, job, kind) in ROUTED {
    let doc = &docs[file];
    let Some(runs_on) = doc["jobs"].get(*job).map(|j| &j["runs-on"]) else { continue };
    if runs_on.as_str() != Some(render(*kind).as_str()) {
      let kind = name(JOB_NAMES, *kind);
      return Err(
        format!("{file}: job {job} runs-on is not the {kind} route of the workflow routing table (#1319)").into(),
      );
    }
  }
  for (file, doc) in &docs {
    for (job, body) in doc["jobs"].as_object().into_iter().flatten() {
      let routed = ROUTED.iter().any(|(f, j, _)| f == file && j == job);
      if !routed && !job_uses_hosted_runner_only(body) {
        return Err(
          format!(
            "{file}: job {job} can take a self-hosted runner without a row in the workflow routing table (#1319)"
          )
          .into(),
        );
      }
    }
  }
  Ok(())
}

/// `workflow-route render <job>` prints a job's `runs-on`; `workflow-route key=value...` prints the
/// runner of one run, given every input.
pub(crate) fn execute(args: &[String]) -> Check {
  if let [mode, job] = args {
    if mode == "render" {
      println!("{}", render(parse(JOB_NAMES, "job", job)?));
      return Ok(());
    }
  }
  let mut fields = BTreeMap::new();
  for arg in args {
    let (key, value) = arg.split_once('=').ok_or_else(|| format!("expected key=value, got {arg}"))?;
    if fields.insert(key, value).is_some() {
      return Err(format!("duplicate {key}").into());
    }
  }
  let mut take = |key: &str| fields.remove(key).ok_or_else(|| format!("missing {key}"));
  let run = Run {
    event:    parse(EVENT_NAMES, "event", take("event")?)?,
    draft:    parse(DRAFT_NAMES, "draft", take("draft")?)?,
    origin:   parse(ORIGIN_NAMES, "origin", take("origin")?)?,
    phase:    parse(PHASE_NAMES, "phase", take("phase")?)?,
    dispatch: parse(DISPATCH_NAMES, "dispatch", take("dispatch")?)?,
    os:       parse(OS_NAMES, "os", take("os")?)?,
    hourly:   parse(HOURLY_NAMES, "hourly", take("hourly")?)?,
  };
  let job = parse(JOB_NAMES, "job", take("job")?)?;
  if let Some(key) = fields.keys().next() {
    return Err(format!("unknown key {key}").into());
  }
  println!("{}", name(RUNNER_NAMES, route(run, job)));
  Ok(())
}
