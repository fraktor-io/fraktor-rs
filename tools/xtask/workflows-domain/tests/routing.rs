// SPDX-License-Identifier: Apache-2.0
use workflows_domain::{
  holds, route, rules, takes_self_hosted, DispatchRunner, Draft, Event, Job, Origin, Os, Phase, Run, Runner,
};

const JOBS: [Job; 8] =
  [Job::Entry, Job::Gate, Job::FastGates, Job::Heavy, Job::Quint, Job::HostLink, Job::QuintFull, Job::LeanProofs];

fn runs() -> Vec<Run> {
  let mut all = vec![];
  for event in [Event::PullRequest, Event::MergeGroup, Event::Push, Event::Schedule, Event::Dispatch] {
    for draft in [Draft::Draft, Draft::Ready] {
      for origin in [Origin::SameRepository, Origin::Fork] {
        for phase in [Phase::BeforeReady, Phase::AfterReady] {
          for dispatch in [DispatchRunner::Hosted, DispatchRunner::Pool] {
            for os in [Os::Linux, Os::Macos] {
              all.push(Run { event, draft, origin, phase, dispatch, os });
            }
          }
        }
      }
    }
  }
  all
}

#[test]
fn rendered_rules_choose_the_routed_runner() {
  for run in runs() {
    for job in JOBS {
      let chosen = rules(job).iter().find(|(when, _)| holds(*when, run)).map(|(_, runner)| *runner);
      assert_eq!(chosen, Some(route(run, job)), "{run:?} {job:?}");
    }
  }
}

#[test]
fn routes_keep_forks_and_drafts_off_the_pools_and_send_ready_required_jobs_to_them() {
  for run in runs().into_iter().filter(|run| run.event == Event::PullRequest) {
    for job in JOBS {
      if run.origin == Origin::Fork || run.draft == Draft::Draft {
        assert!(!takes_self_hosted(run, job), "{run:?} {job:?}");
      }
    }
    if run.origin == Origin::SameRepository && run.draft == Draft::Ready {
      for job in [Job::Entry, Job::Gate, Job::FastGates, Job::Heavy, Job::LeanProofs] {
        assert!(takes_self_hosted(run, job), "{run:?} {job:?}");
      }
    }
  }
  let ready = Run {
    event:    Event::PullRequest,
    draft:    Draft::Ready,
    origin:   Origin::SameRepository,
    phase:    Phase::AfterReady,
    dispatch: DispatchRunner::Hosted,
    os:       Os::Macos,
  };
  assert_eq!(route(ready, Job::HostLink), Runner::MatrixOs);
}

#[test]
fn lean_proofs_take_the_lean_pool_except_for_forks_and_drafts() {
  for run in runs() {
    let expected = match (run.event, run.origin, run.draft) {
      | (Event::PullRequest, Origin::Fork, _) | (Event::PullRequest, _, Draft::Draft) => Runner::Ubuntu2404,
      | _ => Runner::LeanPool,
    };
    assert_eq!(route(run, Job::LeanProofs), expected, "{run:?}");
  }
}
