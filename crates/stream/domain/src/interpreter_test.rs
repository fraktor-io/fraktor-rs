// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use super::{
  CellReuse, ChaseBudget, DriverResumeDecision, EventBudget, StagePanicDecision, StagePanicMoment, StagePanicVerdict,
};

#[test]
fn zero_event_budget_is_already_exhausted() {
  let budget = EventBudget::new(0);

  assert_eq!(budget.remaining(), 0);
  assert_eq!(budget.consume_one(), None);
}

#[test]
fn one_event_budget_allows_exactly_one_event() {
  let budget = EventBudget::new(1);
  assert_eq!(budget.remaining(), 1);

  let exhausted = budget.consume_one().unwrap();
  assert_eq!(exhausted.processed, 1);
  assert_eq!(exhausted.remaining(), 0);
  assert_eq!(exhausted.consume_one(), None);
}

#[test]
fn event_budget_consumes_the_last_event_at_the_unsigned_maximum() {
  let budget = EventBudget::new(u32::MAX);
  assert_eq!(budget.remaining(), u32::MAX);
  let nearly_exhausted = EventBudget { processed: u32::MAX - 1, ..budget };
  assert_eq!(nearly_exhausted.remaining(), 1);

  let exhausted = nearly_exhausted.consume_one().unwrap();
  assert_eq!((exhausted.limit, exhausted.processed), (u32::MAX, u32::MAX));
  assert_eq!(exhausted.remaining(), 0);
  assert_eq!(exhausted.consume_one(), None);
}

#[test]
fn chase_budget_respects_both_the_chase_limit_and_remaining_events() {
  for (limit, events, expected) in
    [(0, u32::MAX, 0), (u32::MAX, 0, 0), (1, u32::MAX, 1), (u32::MAX, 1, 1), (u32::MAX, u32::MAX, u32::MAX)]
  {
    let budget = ChaseBudget::new(limit, events);
    assert_eq!((budget.limit, budget.remaining), (limit, expected), "events={events}");
  }
}

#[test]
fn chase_stops_after_the_last_step_or_when_aborted() {
  let budget = ChaseBudget::new(u32::MAX, 1);
  let exhausted = budget.try_consume().unwrap();
  assert_eq!((exhausted.limit, exhausted.remaining), (u32::MAX, 0));
  assert_eq!(exhausted.try_consume(), None);

  let chased = ChaseBudget::new(u32::MAX, u32::MAX).try_consume().unwrap();
  assert_eq!((chased.limit, chased.remaining), (u32::MAX, u32::MAX - 1));
  let aborted = chased.abort();
  assert_eq!((aborted.limit, aborted.remaining), (u32::MAX, 0));
  assert_eq!(aborted.try_consume(), None);
}

#[test]
fn driver_resume_decision_clears_when_stopped_and_arms_when_exhausted_with_work() {
  for limit in [0, 1, u32::MAX] {
    for pending in [false, true] {
      for was in [false, true] {
        assert!(!DriverResumeDecision::evaluate(true, limit, pending, was).is_resume_pending());
      }
    }
  }
  for was in [false, true] {
    assert!(DriverResumeDecision::evaluate(false, 0, true, was).is_resume_pending());
    assert_eq!(DriverResumeDecision::evaluate(false, 0, false, was).is_resume_pending(), was);
    assert_eq!(DriverResumeDecision::evaluate(false, 1, true, was).is_resume_pending(), was);
    assert_eq!(DriverResumeDecision::evaluate(false, u32::MAX, false, was).is_resume_pending(), was);
  }
}

#[test]
fn only_elements_of_one_to_64_bytes_reuse_a_cell() {
  for (element_size, expected) in [(0, false), (1, true), (63, true), (64, true), (65, false), (usize::MAX, false)] {
    assert_eq!(CellReuse::is_reused(element_size), expected, "element_size={element_size}");
  }
}

#[test]
fn a_panic_is_classified_by_its_moment_and_the_running_stage() {
  use StagePanicMoment::{AsyncCallback, PortEvent, PostStop, PreStart};
  use StagePanicVerdict::{FailSilently, LogAndFail};
  let verdict = |moment, silent| StagePanicDecision::classify(moment, true, true, silent).verdict();
  for silent in [false, true] {
    assert_eq!(verdict(PreStart, silent), LogAndFail);
    assert_eq!(verdict(PostStop, silent), LogAndFail);
    assert_eq!(verdict(AsyncCallback, silent), FailSilently);
  }
  assert_eq!(verdict(PortEvent, true), FailSilently);
  assert_eq!(verdict(PortEvent, false), LogAndFail);
}

#[test]
fn a_panic_goes_on_unless_the_code_of_a_named_stage_runs() {
  use StagePanicMoment::{AsyncCallback, PortEvent, PostStop, PreStart};
  for moment in [PreStart, PortEvent, AsyncCallback, PostStop] {
    for (named, runs) in [(false, false), (false, true), (true, false), (true, true)] {
      for silent in [false, true] {
        let verdict = StagePanicDecision::classify(moment, named, runs, silent).verdict();
        let goes_on = verdict == StagePanicVerdict::ReThrow;
        assert_eq!(goes_on, !(named && runs), "{moment:?}, named: {named}, runs: {runs}, silent: {silent}");
      }
    }
  }
}

#[test]
fn only_a_resume_that_still_waits_is_removed_from_the_buffer() {
  for has_limit in [false, true] {
    for scheduled in [false, true] {
      for popped in [false, true] {
        let expected = matches!((has_limit, scheduled, popped), (true, true, false));
        assert_eq!(DriverResumeDecision::must_remove_queued_resume(has_limit, scheduled, popped), expected);
      }
    }
  }
}
