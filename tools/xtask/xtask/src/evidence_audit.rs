// SPDX-License-Identifier: Apache-2.0
use std::io;

use serde::{Deserialize, Serialize};
use xtask_domain::{
  audit::{audit, normalize, Capture, Check, Job, Step},
  evidence::{binding_valid, bound, verified, Row, RunBinding},
};

use crate::{
  envelope::{plan_for_trees, Event, Graph},
  read_diff,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StepInput {
  name:       String,
  conclusion: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct JobInput {
  name:       String,
  conclusion: String,
  head:       String,
  run:        u64,
  attempt:    u32,
  #[serde(default)]
  steps:      Vec<StepInput>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CheckInput {
  name:       String,
  conclusion: String,
  head:       String,
  #[serde(default)]
  run:        Option<u64>,
  #[serde(default)]
  attempt:    Option<u32>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CaptureInput {
  context: Event,
  jobs:    Vec<JobInput>,
  #[serde(default)]
  checks:  Vec<CheckInput>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AuditInput {
  context: Event,
  old:     Graph,
  new:     Graph,
  jobs:    Vec<JobInput>,
  #[serde(default)]
  checks:  Vec<CheckInput>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct RowJson {
  obligation: String,
  context:    Event,
  passed:     bool,
}

#[derive(Serialize)]
struct CaptureOutput {
  context: Event,
  rows:    Vec<RowJson>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct VerifyInput {
  context: Event,
  old:     Graph,
  new:     Graph,
  rows:    Vec<RowJson>,
}

fn build_capture<'a>(context: &'a Event, jobs: &'a [JobInput], checks: &'a [CheckInput]) -> Capture<'a> {
  Capture {
    binding: context.run_binding(),
    jobs:    jobs
      .iter()
      .map(|j| Job {
        name:       &j.name,
        conclusion: &j.conclusion,
        head:       &j.head,
        run:        j.run,
        attempt:    j.attempt,
        steps:      j.steps.iter().map(|s| Step { name: &s.name, conclusion: &s.conclusion }).collect(),
      })
      .collect(),
    checks:  checks
      .iter()
      .map(|c| Check {
        name:       &c.name,
        conclusion: &c.conclusion,
        head:       &c.head,
        run:        c.run,
        attempt:    c.attempt,
      })
      .collect(),
  }
}

fn run_capture(event: &str, base: &str, head: &str) -> Result<(), String> {
  let input: CaptureInput = serde_json::from_reader(io::stdin().lock()).map_err(|_| "invalid-input".to_owned())?;
  let binding = input.context.run_binding();
  if !bound(binding, RunBinding { event, base, head, ..binding }) || !binding_valid(binding) {
    return Err("invalid-binding".to_owned());
  }
  read_diff(event, base, head, binding.source).map_err(|e| e.to_string())?;
  let capture = build_capture(&input.context, &input.jobs, &input.checks);
  let normalized = normalize(&capture).map_err(|e| e.to_string())?;
  let rows = normalized
    .into_iter()
    .map(|r| RowJson { obligation: r.obligation, context: Event::from_binding(r.binding), passed: r.passed })
    .collect();
  let output = CaptureOutput { context: input.context, rows };
  serde_json::to_writer(io::stdout().lock(), &output).map_err(|e| e.to_string())?;
  println!();
  Ok(())
}

fn run_audit(event: &str, base: &str, head: &str) -> Result<(), String> {
  let mut input: AuditInput = serde_json::from_reader(io::stdin().lock()).map_err(|_| "invalid-input".to_owned())?;
  let binding = input.context.run_binding();
  if !bound(binding, RunBinding { event, base, head, ..binding }) || !binding_valid(binding) {
    return Err("invalid-binding".to_owned());
  }
  let plan =
    plan_for_trees(event, base, head, &input.context, &mut input.old, &mut input.new).map_err(|e| e.to_string())?;
  let capture = build_capture(&input.context, &input.jobs, &input.checks);
  let normalized = audit(&plan, &capture).map_err(|e| e.to_string())?;
  println!(
    "ok {} {} {} {} {} {}:{} rows={}",
    plan.route,
    event,
    base,
    head,
    input.context.stage,
    input.context.run,
    input.context.attempt,
    normalized.len()
  );
  Ok(())
}

fn run_verify(event: &str, base: &str, head: &str) -> Result<(), String> {
  let mut input: VerifyInput = serde_json::from_reader(io::stdin().lock()).map_err(|_| "invalid-input".to_owned())?;
  let binding = input.context.run_binding();
  if !bound(binding, RunBinding { event, base, head, ..binding }) || !binding_valid(binding) {
    return Err("invalid-binding".to_owned());
  }
  let plan =
    plan_for_trees(event, base, head, &input.context, &mut input.old, &mut input.new).map_err(|e| e.to_string())?;
  let rows: Vec<Row<'_>> = input
    .rows
    .iter()
    .map(|r| Row { obligation: &r.obligation, binding: r.context.run_binding(), passed: r.passed })
    .collect();
  verified(&plan, binding, &rows).map_err(|e| e.to_string())?;
  println!(
    "ok {} {} {} {} {} {}:{} rows={}",
    plan.route,
    event,
    base,
    head,
    input.context.stage,
    input.context.run,
    input.context.attempt,
    rows.len()
  );
  Ok(())
}

pub fn execute(args: &[String]) -> Result<(), String> {
  let [mode, event, base, head] = args else {
    return Err("usage: xtask <audit|capture|verify> <pull_request|merge_group> <base> <head>".to_owned());
  };
  if !matches!(event.as_str(), "pull_request" | "merge_group") {
    return Err("invalid-binding".to_owned());
  }
  match mode.as_str() {
    | "capture" => run_capture(event, base, head),
    | "audit" => run_audit(event, base, head),
    | "verify" => run_verify(event, base, head),
    | _ => Err("unknown-command".to_owned()),
  }
}
