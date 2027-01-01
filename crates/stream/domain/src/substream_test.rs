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

extern crate std;

use core::time::Duration;
use std::string::ToString;

use super::{
  InnerSourceTurn, SourceSinkEnd, SourceSinkPull, SourceSinkState, SplitFailure, SplitHandover, TimeoutLength,
  TimerNumbers,
};
use crate::supervision::SupervisionDirective;

#[test]
fn a_new_number_follows_the_booked_ones() {
  let mut numbers = TimerNumbers::new();
  assert_eq!(numbers, TimerNumbers::default());
  assert_eq!([numbers.book(None), numbers.book(None), numbers.book(None)], [Some(0), Some(1), Some(2)]);
}

#[test]
fn a_key_with_a_timer_keeps_its_number() {
  let mut numbers = TimerNumbers::new();
  assert_eq!(numbers.book(None), Some(0));
  assert_eq!(numbers.book(Some(0)), Some(0));
  assert_eq!(numbers.book(None), Some(1), "the replacement took no number");
}

#[test]
fn numbers_that_were_given_back_come_before_new_ones() {
  let mut numbers = TimerNumbers::new();
  for number in 0..4 {
    assert_eq!(numbers.book(None), Some(number));
  }
  numbers.release(0);
  numbers.release(2);
  assert_eq!(numbers.book(None), Some(2));
  numbers.release(3);
  assert_eq!([numbers.book(None), numbers.book(None), numbers.book(None)], [Some(3), Some(0), Some(4)]);
}

#[test]
fn a_timeout_of_whole_milliseconds_is_written_in_milliseconds() {
  for (millis, text) in [
    (0, "0 milliseconds"),
    (1, "1 millisecond"),
    (2, "2 milliseconds"),
    (300, "300 milliseconds"),
    (1_000, "1000 milliseconds"),
    (2_000, "2000 milliseconds"),
    (5_000, "5000 milliseconds"),
    (60_000, "60000 milliseconds"),
    (u64::MAX, "18446744073709551615 milliseconds"),
  ] {
    assert_eq!(TimeoutLength::from(Duration::from_millis(millis)).to_string(), text);
  }
}

#[test]
fn a_timeout_with_a_part_below_a_millisecond_keeps_it() {
  for (nanos, text) in [
    (1, "1 nanosecond"),
    (999, "999 nanoseconds"),
    (1_000, "1 microsecond"),
    (1_001, "1001 nanoseconds"),
    (1_500_000, "1500 microseconds"),
    (1_000_001, "1000001 nanoseconds"),
  ] {
    assert_eq!(TimeoutLength::from(Duration::from_nanos(nanos)).to_string(), text);
  }
  assert_eq!(TimeoutLength::from(Duration::MAX).to_string(), "18446744073709551615999999999 nanoseconds");
}

#[test]
fn only_an_open_substream_lets_the_strategy_drop_an_element() {
  assert_eq!(SplitFailure::decide(None), SplitFailure::FailStage);
  assert_eq!(SplitFailure::decide(Some(SupervisionDirective::Resume)), SplitFailure::DropElement);
  for directive in [SupervisionDirective::Stop, SupervisionDirective::Restart] {
    assert_eq!(SplitFailure::decide(Some(directive)), SplitFailure::FailStage);
  }
}

#[test]
fn a_substream_is_pushed_only_to_an_open_outlet_with_demand() {
  for available in [false, true] {
    for first in [false, true] {
      assert_eq!(SplitHandover::decide(true, available, first), SplitHandover::CompleteStage);
    }
  }
  for first in [false, true] {
    assert_eq!(SplitHandover::decide(false, false, first), SplitHandover::WaitForDemand);
  }
  assert_eq!(SplitHandover::decide(false, true, true), SplitHandover::PushSubstream);
  assert_eq!(SplitHandover::decide(false, true, false), SplitHandover::PullElement);
}

#[test]
fn only_the_first_pull_of_a_source_sink_stops_its_timer() {
  let (pulled, first) = SourceSinkState::default().pull();
  assert_eq!(first, SourceSinkPull::First);
  let (unchanged, second) = pulled.pull();
  assert_eq!(second, SourceSinkPull::Later);
  assert_eq!(unchanged, pulled);
  assert_ne!(pulled, SourceSinkState::new());
}

#[test]
fn the_end_of_an_upstream_goes_through_a_source_that_is_open() {
  assert_eq!([false, true].map(SourceSinkEnd::of_upstream), [SourceSinkEnd::ThroughSource, SourceSinkEnd::StageAlone]);
  assert_eq!([false, true].map(SourceSinkState::cancels_upstream), [true, false]);
}

#[test]
fn a_shown_element_passes_no_other_and_needs_demand() {
  for ordered in [true, false] {
    for (available, waits) in [(true, false), (true, true), (false, false), (false, true)] {
      let expected = if available && !waits { InnerSourceTurn::AtOnce } else { InnerSourceTurn::Queued };
      assert_eq!(InnerSourceTurn::of_elements(ordered, available, waits, true), expected);
    }
  }
}

#[test]
fn only_a_concatenation_queues_a_source_without_elements() {
  for ordered in [true, false] {
    let waiting = if ordered { InnerSourceTurn::Queued } else { InnerSourceTurn::Discarded };
    assert_eq!(InnerSourceTurn::of_elements(ordered, true, false, false), InnerSourceTurn::Discarded);
    assert_eq!(InnerSourceTurn::of_elements(ordered, true, true, false), waiting);
    assert_eq!(InnerSourceTurn::of_elements(ordered, false, false, false), waiting);
  }
}

#[test]
fn a_shown_failure_waits_only_in_a_concatenation() {
  for (available, waits) in [(true, false), (true, true), (false, false), (false, true)] {
    assert_eq!(InnerSourceTurn::of_failure(false, available, waits), InnerSourceTurn::AtOnce);
    let expected = if available && !waits { InnerSourceTurn::AtOnce } else { InnerSourceTurn::Queued };
    assert_eq!(InnerSourceTurn::of_failure(true, available, waits), expected);
  }
}
