// SPDX-License-Identifier: Apache-2.0
use pr_readiness_domain::{
  combine, core, counts, gate, gate_job, merge_group_core, merge_group_counts, merge_job, required, state, Core, Count,
  Job, Run, Status, Suite, Threads, Workflow,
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

#[test]
fn core_classifies_every_job_combination() {
  let jobs = [Job::Missing, Job::Running, Job::Succeeded, Job::Skipped, Job::Failed];
  for tests in jobs {
    for lints in jobs {
      for fast in jobs {
        for check in jobs {
          for docs in jobs {
            let all = [tests, lints, fast, check, docs];
            let trio = [tests, lints, check];
            let expected = if all.contains(&Job::Failed) {
              Core::Failed
            } else if all.iter().any(|j| matches!(j, Job::Missing | Job::Running)) {
              Core::Pending
            } else if trio.iter().all(|j| *j == Job::Succeeded) {
              if fast == Job::Succeeded {
                Core::Passed
              } else {
                Core::Skipped
              }
            } else if trio.iter().all(|j| *j == Job::Skipped) {
              match (docs, fast) {
                | (Job::Succeeded, Job::Skipped) => Core::DocsOnly,
                | (Job::Skipped, _) => Core::Draft,
                | _ => Core::Skipped,
              }
            } else {
              Core::Skipped
            };
            assert_eq!(
              core(tests, lints, fast, check, docs),
              expected,
              "tests={tests:?} lints={lints:?} fast={fast:?} check={check:?} docs={docs:?}"
            );
          }
        }
      }
    }
  }
}

#[test]
fn merge_group_core_classifies_every_job_combination() {
  let jobs = [Job::Missing, Job::Running, Job::Succeeded, Job::Skipped, Job::Failed];
  for fast in jobs {
    for preflight in jobs {
      for tests in jobs {
        for docs in jobs {
          let all = [fast, preflight, tests, docs];
          let pipeline = [fast, preflight, tests];
          let expected = if all.contains(&Job::Failed) {
            Core::Failed
          } else if all.iter().any(|j| matches!(j, Job::Missing | Job::Running)) {
            Core::Pending
          } else if pipeline.iter().all(|j| *j == Job::Succeeded) && docs == Job::Skipped {
            Core::Passed
          } else if pipeline.iter().all(|j| *j == Job::Skipped) && docs == Job::Succeeded {
            Core::DocsOnly
          } else {
            Core::Skipped
          };
          assert_eq!(
            merge_group_core(fast, preflight, tests, docs),
            expected,
            "fast={fast:?} preflight={preflight:?} tests={tests:?} docs={docs:?}"
          );
        }
      }
    }
  }
}

#[test]
fn merge_group_counts_and_job_folding_cover_every_case() {
  for event in [false, true] {
    for canonical in [false, true] {
      let expected = if event && canonical { Count::Counted } else { Count::Ignored };
      assert_eq!(merge_group_counts(event, canonical), expected);
    }
  }

  let jobs = [Job::Missing, Job::Running, Job::Succeeded, Job::Skipped, Job::Failed];
  for a in jobs {
    for b in jobs {
      let expected = if a == Job::Failed || b == Job::Failed {
        Job::Failed
      } else if a == Job::Running || b == Job::Running {
        Job::Running
      } else if a == Job::Missing || b == Job::Missing {
        Job::Missing
      } else if a == Job::Skipped || b == Job::Skipped {
        Job::Skipped
      } else {
        Job::Succeeded
      };
      assert_eq!(merge_job(a, b), expected, "a={a:?} b={b:?}");
    }
  }

  let runs = [Run::Missing, Run::Running, Run::Cancelled, Run::Failed, Run::Succeeded];
  for r in runs {
    for j in jobs {
      let result = gate_job(r, j);
      assert_eq!(result == Run::Succeeded, r == Run::Succeeded && j == Job::Succeeded, "r={r:?} j={j:?}");
      if j == Job::Skipped || j == Job::Failed {
        assert!(matches!(result, Run::Failed | Run::Cancelled), "r={r:?} j={j:?} -> {result:?}");
      }
    }
  }
}
