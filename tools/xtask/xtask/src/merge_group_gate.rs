// SPDX-License-Identifier: Apache-2.0
use check_domain::merge_group_gate::{
  ci_itf_mbt_runs, ci_quint_runs, downstream_workflow_run_triggered, fraktor_ci_gate, lean_verify_gate,
  merge_group_tests_run, nextest_shards_complete, quint_verify_full_schedule_runs, quint_verify_gate,
  quint_verify_pr_runs, DownstreamWorkflow, FraktorGateInput, GateVerdict, JobOutcome, LeanVerifyGateInput,
  QuintVerifyGateInput, TriggerEvent,
};
use std::{fs, path::Path};

pub(super) fn parse_event(raw: &str) -> Result<TriggerEvent, String> {
  match raw {
    | "pull_request" => Ok(TriggerEvent::PullRequest),
    | "merge_group" => Ok(TriggerEvent::MergeGroup),
    | "push_main" => Ok(TriggerEvent::PushMain),
    | "workflow_dispatch" => Ok(TriggerEvent::WorkflowDispatch),
    | "schedule" => Ok(TriggerEvent::Schedule),
    | _ => Err(format!("unknown trigger event: {raw}")),
  }
}

fn parse_bool(raw: &str) -> Result<bool, String> {
  match raw {
    | "true" => Ok(true),
    | "false" => Ok(false),
    | _ => Err(format!("unknown bool: {raw}")),
  }
}

pub(super) fn parse_outcome(raw: &str) -> Result<JobOutcome, String> {
  match raw {
    | "success" => Ok(JobOutcome::Success),
    | "failure" => Ok(JobOutcome::Failure),
    | "cancelled" => Ok(JobOutcome::Cancelled),
    | "skipped" => Ok(JobOutcome::Skipped),
    | _ => Err(format!("unknown job outcome: {raw}")),
  }
}

fn parse_downstream(raw: &str) -> Result<DownstreamWorkflow, String> {
  match raw {
    | "quint_result_record" => Ok(DownstreamWorkflow::QuintResultRecord),
    | "quint_net" => Ok(DownstreamWorkflow::QuintNet),
    | "pr_readiness" => Ok(DownstreamWorkflow::PrReadiness),
    | _ => Err(format!("unknown downstream workflow: {raw}")),
  }
}

fn verdict_str(verdict: GateVerdict) -> &'static str {
  if matches!(verdict, GateVerdict::Pass) {
    "pass"
  } else {
    "fail"
  }
}

fn check_wf(root: &Path, name: &str, needles: &[&str]) -> Result<(), String> {
  let path = root.join(".github/workflows").join(name);
  let text = fs::read_to_string(&path).map_err(|err| format!("failed to read {}: {err}", path.display()))?;
  for needle in needles {
    if !text.contains(needle) {
      return Err(format!("workflow contract mismatch ({name}): missing `{needle}`"));
    }
  }
  Ok(())
}

fn audit_workflows(root: &Path) -> Result<(), String> {
  check_wf(root, "ci.yml", &[
    "if: ${{ !cancelled() && github.event_name == 'pull_request' && needs.pr-ci-jobs.outputs.docs-only != 'true' && !github.event.pull_request.draft }}",
    "FRAKTOR_MBT_MODE: cache",
    "FRAKTOR_MBT_MODE: live",
    "itf-cache verify --require-full-coverage",
    "if: ${{ !cancelled() && github.event_name != 'pull_request' && github.event_name != 'merge_group' && (github.event_name != 'workflow_dispatch' || inputs.jobs == 'all' || inputs.jobs == 'quint') && needs.pr-ci-jobs.outputs.docs-only != 'true' && (github.event_name != 'schedule' || github.event.schedule == '17 3 * * *' || (needs.schedule-gate.result == 'success' && needs.schedule-gate.outputs.defer != 'true')) }}",
    "if: ${{ !cancelled() && github.event_name != 'pull_request' && github.event_name != 'merge_group' && needs.quint-parts.result == 'success' && (github.event_name != 'workflow_dispatch' || inputs.jobs == 'all' || inputs.jobs == 'quint') }}",
  ])?;
  check_wf(root, "main-pr-ci.yml", &[
    "name: Fraktor CI Gate",
    "ITF_MBT_RAN: ${{ needs.ci.outputs.itf-mbt-ran }}",
    "QUINT_PR_CHECKS_NEEDED: ${{ needs.ci.outputs.quint-pr-checks-needed }}",
    "QUINT_PR_CHECKS_RAN: ${{ needs.ci.outputs.quint-pr-checks-ran }}",
    "PR_CI_HOSTED_PLATFORM_CHECKS_MODE: ${{ vars.PR_CI_HOSTED_PLATFORM_CHECKS_MODE }}",
    "if [[ \"$EVENT\" == merge_group ]]; then",
    "if [[ \"$EVENT\" == pull_request && \"$PR_CI_HOSTED_PLATFORM_CHECKS_MODE\" == off ]]; then",
    "::warning::",
    "if [[ \"$ITF_MBT_RAN\" != true ]]; then",
    "if [[ \"$QUINT_PR_CHECKS_NEEDED\" != false && \"$QUINT_PR_CHECKS_RAN\" != true ]]; then",
  ])?;
  check_wf(
    root,
    "quint-verify.yml",
    &[
      "name: Quint Verify Gate",
      "github.event_name == 'pull_request'\n      && needs.changes.outputs.should_run == 'true'",
      "if: github.event_name == 'pull_request' && needs.changes.outputs.full_count != ''",
      "github.event_name == 'schedule' && github.event.schedule == '37 18 * * 6'\n      || github.event_name == 'workflow_dispatch' && inputs.spec != ''",
      "github.event_name != 'merge_group'",
    ],
  )?;
  check_wf(root, "lean-verify.yml", &["name: Lean Verify Gate", "merge_group:"])?;
  check_wf(root, "quint-result-record.yml", &["github.event.workflow_run.event == 'pull_request'"])?;
  check_wf(root, "quint-net.yml", &[
    "github.event.workflow_run.event == 'schedule'",
    "github.event.workflow_run.event == 'push'",
    "github.event.workflow_run.event == 'workflow_dispatch'",
    "quint-net watch",
    "quint-net sweep",
  ])?;
  check_wf(root, "pr-readiness.yml", &["workflows: [PR Review Signal]"])
}

pub fn execute(args: &[String]) -> Result<(), String> {
  let slices: Vec<&str> = args.iter().map(String::as_str).collect();
  let out = match slices.as_slice() {
    | ["merge-group-gate", "audit-workflows", root] => {
      audit_workflows(Path::new(root))?;
      "ok".to_string()
    },
    | ["merge-group-gate", "ci-quint", e, disp] => {
      ci_quint_runs(parse_event(e)?, parse_bool(disp)?).to_string()
    },
    | ["merge-group-gate", "ci-itf-mbt", e, d, dr] => {
      ci_itf_mbt_runs(parse_event(e)?, parse_bool(d)?, parse_bool(dr)?).to_string()
    },
    | ["merge-group-gate", "quint-verify", e, due, dr] => {
      quint_verify_pr_runs(parse_event(e)?, parse_bool(due)?, parse_bool(dr)?).to_string()
    },
    | ["merge-group-gate", "quint-schedule", e] => quint_verify_full_schedule_runs(parse_event(e)?).to_string(),
    | ["merge-group-gate", "downstream", wf, e] => {
      downstream_workflow_run_triggered(parse_downstream(wf)?, parse_event(e)?).to_string()
    },
    | ["merge-group-gate", "tests-run", e, d] => merge_group_tests_run(parse_event(e)?, parse_bool(d)?).to_string(),
    | ["merge-group-gate", "shards-complete", shards @ .., all_ok] => {
      let outcomes = shards.iter().map(|shard| parse_outcome(shard)).collect::<Result<Vec<_>, _>>()?;
      let succeeded = outcomes.iter().filter(|outcome| **outcome == JobOutcome::Success).count();
      nextest_shards_complete(succeeded as u32, outcomes.len() as u32, parse_bool(all_ok)?).to_string()
    },
    | ["merge-group-gate", "fraktor-gate", e, d, dr, ci, chk, fg, dc, fc, imr, qpn, qpr, mgp, mgt] => {
      verdict_str(fraktor_ci_gate(FraktorGateInput {
        event:                        parse_event(e)?,
        docs_only:                    parse_bool(d)?,
        draft:                        parse_bool(dr)?,
        ci_result:                    parse_outcome(ci)?,
        check_result:                 parse_outcome(chk)?,
        fast_gates_result:            parse_outcome(fg)?,
        docs_check_result:            parse_outcome(dc)?,
        full_check:                   parse_bool(fc)?,
        itf_mbt_ran:                  parse_bool(imr)?,
        quint_pr_checks_needed:       parse_bool(qpn)?,
        quint_pr_checks_ran:          parse_bool(qpr)?,
        merge_group_preflight_result: parse_outcome(mgp)?,
        merge_group_tests_result:     parse_outcome(mgt)?,
      }))
      .to_string()
    },
    | ["merge-group-gate", "quint-gate", e, dr, ch, sr, fn_, pr, full] => {
      verdict_str(quint_verify_gate(QuintVerifyGateInput {
        event: parse_event(e)?,
        draft: parse_bool(dr)?,
        changes_result: parse_outcome(ch)?,
        should_run: parse_bool(sr)?,
        full_needed: parse_bool(fn_)?,
        verify_pr_result: parse_outcome(pr)?,
        verify_full_result: parse_outcome(full)?,
      }))
      .to_string()
    },
    | ["merge-group-gate", "lean-gate", e, dr, ch, sr, v] => verdict_str(lean_verify_gate(LeanVerifyGateInput {
      event: parse_event(e)?,
      draft: parse_bool(dr)?,
      changes_result: parse_outcome(ch)?,
      should_run: parse_bool(sr)?,
      verify_result: parse_outcome(v)?,
    }))
    .to_string(),
    | _ => return Err("usage: xtask merge-group-gate <subcommand> ...".into()),
  };
  println!("{out}");
  Ok(())
}
