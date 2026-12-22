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

use super::TailChoppingSchedule;
use crate::routing::TailChoppingStep;

#[test]
fn an_empty_schedule_has_no_candidate_or_interval_timer() {
  let mut schedule = TailChoppingSchedule::new(0);
  assert_eq!(schedule.next_candidate(), TailChoppingStep::Exhausted);
  assert!(!schedule.should_arm_next_interval());
  assert!(!schedule.is_completed());
}

#[test]
fn an_interval_is_armed_only_while_an_unsent_routee_remains() {
  let mut schedule = TailChoppingSchedule::new(2);
  assert_eq!(schedule.next_candidate(), TailChoppingStep::SendTo(0));
  assert!(schedule.should_arm_next_interval());

  assert_eq!(schedule.next_candidate(), TailChoppingStep::SendTo(1));
  assert!(!schedule.should_arm_next_interval());
}

#[test]
fn the_first_completion_wins_and_disarms_the_interval() {
  let mut schedule = TailChoppingSchedule::new(2);
  assert_eq!(schedule.next_candidate(), TailChoppingStep::SendTo(0));
  assert!(schedule.should_arm_next_interval());

  assert!(schedule.complete());
  assert!(schedule.is_completed());
  assert!(!schedule.complete());
  assert!(!schedule.should_arm_next_interval());
  assert_eq!(schedule.next_candidate(), TailChoppingStep::AlreadyCompleted);
}

#[test]
fn a_scheduling_duration_must_be_at_least_one_nanosecond() {
  assert!(!TailChoppingSchedule::is_positive_duration(0));
  assert!(TailChoppingSchedule::is_positive_duration(1));
}
