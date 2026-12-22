// SPDX-License-Identifier: Apache-2.0
use quint_tool_runs_domain::{is_checked, verdict, SpecRuns, Verdict};

const PASSED: SpecRuns = SpecRuns { readable: true, defines_run: true, all_ran: true, none_failed: true };

#[test]
fn only_a_pull_request_leaves_an_unselected_spec_out() {
  for pull_request in [false, true] {
    for runner_changed in [false, true] {
      for selected in [false, true] {
        let left_out = pull_request && !runner_changed && !selected;
        assert_eq!(is_checked(pull_request, runner_changed, selected), !left_out);
      }
    }
  }
}

#[test]
fn each_missing_fact_has_its_own_verdict() {
  assert_eq!(verdict(PASSED), Verdict::Passed);
  assert_eq!(verdict(SpecRuns { readable: false, ..PASSED }), Verdict::Unreadable);
  assert_eq!(verdict(SpecRuns { defines_run: false, ..PASSED }), Verdict::NoRun);
  assert_eq!(verdict(SpecRuns { all_ran: false, ..PASSED }), Verdict::NotExecuted);
  assert_eq!(verdict(SpecRuns { none_failed: false, ..PASSED }), Verdict::Failed);
}

#[test]
fn an_unexecuted_run_is_reported_before_a_failed_one() {
  assert_eq!(verdict(SpecRuns { all_ran: false, none_failed: false, ..PASSED }), Verdict::NotExecuted);
}
