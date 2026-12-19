// SPDX-License-Identifier: Apache-2.0
use pr_readiness_domain::{
  combine, counts, gate, required, state, Core, Count, Job, Run, Status, Suite, Threads, Workflow,
};

#[test]
fn unknown_without_blockers_stays_pending() {
  let mut threads = Threads::default();
  assert_eq!(threads.verdict("UNKNOWN").0, "pending");
  threads.page(2, vec![("a".into(), true)], true, Some("next")).unwrap();
  assert_eq!(threads.verdict("UNKNOWN").0, "pending");
  threads.page(2, vec![("b".into(), true)], false, None).unwrap();
  assert_eq!(threads.verdict("UNKNOWN").0, "pending");

  let mut single = Threads::default();
  single.page(1, vec![("a".into(), true)], false, None).unwrap();
  assert_eq!(single.verdict("UNKNOWN").0, "pending");
}

#[test]
fn a_finished_tag_cannot_finish_its_suite() {
  for (workflow, tag, finished) in
    [(Workflow::Lean, Job::Failed, Run::Failed), (Workflow::Tests, Job::Skipped, Run::Succeeded)]
  {
    let green = |suite, workflow| Suite { suite, workflow, state: Run::Succeeded, count: Count::Counted };
    for (run, expected, status) in [(Run::Running, Count::Running, "pending"), (finished, Count::Ignored, "success")] {
      let count = counts(false, true, tag, run);
      let suites =
        [green(1, Workflow::Lean), green(2, Workflow::Tests), Suite { suite: 3, workflow, state: run, count }];
      let runs = required(Run::Succeeded, state(&suites, Workflow::Lean), state(&suites, Workflow::Tests));
      let observed = combine(Status("success", String::new()), gate(false, runs, Core::Passed));
      assert_eq!((count, observed.0), (expected, status), "{workflow:?} {tag:?} {run:?}");
    }
  }
}
