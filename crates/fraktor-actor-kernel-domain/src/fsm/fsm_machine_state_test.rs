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

use crate::fsm::FsmMachineState;
use crate::fsm::FsmStopKind;

#[test]
fn terminate_runs_once_per_recorded_reason_and_stay_rearms() {
  let mut fsm = FsmMachineState::new(1, 0);
  let d1 = fsm.terminate(FsmStopKind::Failure, None, None, true);
  assert!(d1.proceed && d1.invoke_handler);
  assert!(fsm.alive);
  assert_eq!(fsm.handler_calls, 1);
  assert_eq!(fsm.since_clear, 1);
  assert_eq!(fsm.last_handler_reason, Some(FsmStopKind::Failure));

  // Second terminate while reason is recorded is ignored.
  let d2 = fsm.terminate(FsmStopKind::Shutdown, None, None, false);
  assert!(!d2.proceed && !d2.invoke_handler);
  assert!(!fsm.alive);
  assert_eq!(fsm.handler_calls, 1);
  assert_eq!(fsm.since_clear, 1);

  // Restart with a fresh running machine and verify stay clears the reason.
  let mut fsm = FsmMachineState::new(1, 0);
  fsm.terminate(FsmStopKind::Failure, None, None, true);
  let t = fsm.make_transition(None, Some(1), true);
  assert!(t.moved && !t.reported && t.clears_stop_reason);
  assert_eq!(fsm.stop_reason, None);
  assert_eq!(fsm.since_clear, 0);

  let d3 = fsm.terminate(FsmStopKind::Shutdown, None, None, false);
  assert!(d3.proceed && d3.invoke_handler);
  assert_eq!(fsm.handler_calls, 2);
  assert_eq!(fsm.last_handler_reason, Some(FsmStopKind::Shutdown));
  assert_eq!(fsm.last_handler_data, 1);
}

#[test]
fn terminate_installs_stopping_data_before_handler() {
  let mut fsm = FsmMachineState::new(1, 0);
  let d = fsm.terminate(FsmStopKind::Failure, None, Some(7), false);
  assert!(d.proceed && d.invoke_handler && d.use_new_data);
  assert_eq!(fsm.last_handler_data, 7);
  assert_eq!(fsm.last_stop_arg_data, 7);
}

#[test]
fn goto_same_state_reports_but_stay_does_not() {
  let mut fsm = FsmMachineState::new(0, 0);
  let same = fsm.make_transition(Some(0), Some(1), true);
  assert!(same.moved && same.reported);
  assert!(fsm.notified_on_last_step);
  assert_eq!(fsm.last_from, 0);
  assert_eq!(fsm.last_to, 0);
  assert_eq!(fsm.transition_prev_data, 0);
  assert_eq!(fsm.transition_next_data, 1);
  assert_eq!(fsm.next_state_data, None);

  let stay = fsm.make_transition(None, None, true);
  assert!(stay.moved && !stay.reported);
  assert!(!fsm.notified_on_last_step);
  assert!(fsm.stayed_on_last_step);
  assert_eq!(fsm.next_state_data, None);
}

#[test]
fn missing_target_does_not_move_or_report() {
  let mut fsm = FsmMachineState::new(0, 0);
  let missing = fsm.make_transition(Some(99), Some(1), false);
  assert!(!missing.moved && !missing.reported && !missing.clears_stop_reason);
  assert_eq!(fsm.state, 0);
  assert_eq!(fsm.data, 0);
}
