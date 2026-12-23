// SPDX-License-Identifier: Apache-2.0
//! The concurrency group that the runs of a status publisher share (#2510).

/// A workflow whose run reads every open pull request and publishes one status per head.
pub struct Publisher {
  pub file:       &'static str,
  /// The fixed group of every run without a group of its own.
  pub group:      &'static str,
  /// The clauses of the group expression that give a run a group of its own, in order.
  pub own:        &'static [&'static str],
  /// The only jobs that may have an `if`, with that `if`.
  pub conditions: &'static [(&'static str, &'static str)],
  /// Every job with its reviewed `timeout-minutes`.
  pub limits:     &'static [(&'static str, u64)],
}

pub const PUBLISHERS: &[Publisher] = &[
  Publisher {
    file:       "pr-readiness.yml",
    group:      "pr-readiness",
    own:        &[
      "github.event_name == 'push' && format('pr-readiness-push-{0}', github.sha)",
      "github.event_name == 'merge_group' && format('pr-readiness-run-{0}', github.run_id)",
    ],
    conditions: &[
      ("reconcile", "${{ github.event_name != 'merge_group' }}"),
      ("merge-group", "${{ github.event_name == 'merge_group' }}"),
    ],
    limits:     &[("trusted-build", 10), ("reconcile", 10), ("merge-group", 10)],
  },
  // Every run shares the group (#2211).
  Publisher {
    file:       "ci-success.yml",
    group:      "ci-success",
    own:        &[],
    conditions: &[],
    limits:     &[("trusted-build", 4), ("publish", 10)],
  },
];

/// How a publisher queues its runs, as check-workflows read it.
pub struct PublisherQueue {
  /// Every run without a reviewed group of its own joins one fixed group with a single waiting
  /// slot, and no job has a group of its own.
  pub one_queue:    bool,
  /// Every run that must not be replaced has a group of its own.
  pub keeps_own:    bool,
  /// A new run never cancels the active one.
  pub keeps_active: bool,
  /// No job or step has an unreviewed `if` or a `continue-on-error`: none is skipped and none hides
  /// a failure.
  pub never_silent: bool,
  /// Every job has the reviewed time limit.
  pub jobs_limited: bool,
}

/// Why runs could pile up or the published status could stay behind the newest evidence.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PublisherQueueFault {
  /// Runs that read the same evidence overlap and pile up.
  SplitQueue,
  /// A run that no other run stands in for can be replaced while it waits.
  ReplacesOwnRun,
  /// Steady events cancel every run before it publishes.
  CancelsActive,
  /// A run that skips a job or step, or hides its failure, can replace a waiting run that would
  /// have read.
  SilentRun,
  /// A hung job holds the queue of every pull request longer than reviewed.
  LongJob,
}

/// Accept only one shared queue beside the reviewed groups, whose active run finishes, whose jobs
/// and steps are not skipped and hide no failure, and whose jobs are limited; otherwise name the
/// first fault.
pub fn publisher_queue_fault(q: &PublisherQueue) -> Option<PublisherQueueFault> {
  if !q.one_queue {
    Some(PublisherQueueFault::SplitQueue)
  } else if !q.keeps_own {
    Some(PublisherQueueFault::ReplacesOwnRun)
  } else if !q.keeps_active {
    Some(PublisherQueueFault::CancelsActive)
  } else if !q.never_silent {
    Some(PublisherQueueFault::SilentRun)
  } else if !q.jobs_limited {
    Some(PublisherQueueFault::LongJob)
  } else {
    None
  }
}
