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

//! Unit tests for [`AcceptCredit`](super::AcceptCredit).

use crate::io::tcp::{AcceptCredit, AcceptStep};

/// The steps until the listener waits.
fn steps(credit: &mut AcceptCredit) -> [Option<AcceptStep>; 3] {
  let steps = [(); 3].map(|()| credit.advance());
  assert_eq!(steps[2], None, "a listener stops after two steps");
  steps
}

#[test]
fn a_turn_takes_as_many_connections_as_the_limit() {
  let mut credit = AcceptCredit::push(2);
  assert_eq!(steps(&mut credit), [Some(AcceptStep::Wait), None, None]);
  for next in [AcceptStep::Try, AcceptStep::Wait, AcceptStep::Try, AcceptStep::Wait] {
    credit.arrived();
    assert_eq!(steps(&mut credit), [Some(AcceptStep::Take), Some(next), None]);
  }
}

#[test]
fn a_turn_that_ends_early_gives_the_next_one_the_full_limit() {
  let mut credit = AcceptCredit::push(3);
  credit.arrived();
  assert_eq!(steps(&mut credit), [Some(AcceptStep::Take), Some(AcceptStep::Try), None]);
  credit.ended();
  assert_eq!(credit, AcceptCredit::push(3));
}

#[test]
fn a_listener_in_pull_mode_accepts_what_it_was_asked_for_last() {
  let mut credit = AcceptCredit::pull();
  assert_eq!(steps(&mut credit), [None; 3]);
  credit.resume(i32::MAX);
  assert_eq!(steps(&mut credit), [Some(AcceptStep::Wait), None, None]);
  credit.resume(1);
  credit.arrived();
  assert_eq!(steps(&mut credit), [Some(AcceptStep::Take), None, None]);
}

#[test]
fn a_connection_that_arrives_after_its_credit_was_taken_away_waits_for_the_next_one() {
  for batch_size in [0, -1, i32::MIN] {
    let mut credit = AcceptCredit::pull();
    credit.resume(1);
    assert_eq!(steps(&mut credit), [Some(AcceptStep::Wait), None, None]);
    credit.resume(batch_size);
    assert_eq!(steps(&mut credit), [Some(AcceptStep::Cancel), None, None]);
    credit.arrived();
    assert_eq!(steps(&mut credit), [None; 3]);
    credit.resume(1);
    assert_eq!(steps(&mut credit), [Some(AcceptStep::Take), None, None]);
  }
}

#[test]
fn a_credit_that_comes_while_a_request_is_taken_back_asks_again() {
  let mut credit = AcceptCredit::pull();
  credit.resume(1);
  assert_eq!(credit.advance(), Some(AcceptStep::Wait));
  credit.resume(0);
  assert_eq!(credit.advance(), Some(AcceptStep::Cancel));
  credit.resume(2);
  assert_eq!(credit.advance(), None);
  credit.ended();
  assert_eq!(steps(&mut credit), [Some(AcceptStep::Wait), None, None]);
}

#[test]
fn push_mode_honors_zero_credit_replacement_for_the_current_turn() {
  for batch_size in [0, -1, i32::MIN] {
    let mut credit = AcceptCredit::push(2);
    assert_eq!(steps(&mut credit), [Some(AcceptStep::Wait), None, None]);
    credit.resume(batch_size);
    assert_eq!(steps(&mut credit), [None, None, None]);
    credit.arrived();
    assert_eq!(steps(&mut credit), [Some(AcceptStep::Wait), None, None]);
    credit.arrived();
    assert_eq!(steps(&mut credit), [Some(AcceptStep::Take), Some(AcceptStep::Try), None]);
    credit.arrived();
    assert_eq!(steps(&mut credit), [Some(AcceptStep::Take), Some(AcceptStep::Wait), None]);
  }
}

#[test]
fn push_mode_zero_credit_before_first_wait_defers_first_turn() {
  let mut credit = AcceptCredit::push(2);
  credit.resume(0);
  assert_eq!(steps(&mut credit), [Some(AcceptStep::Wait), None, None]);
  credit.arrived();
  assert_eq!(steps(&mut credit), [Some(AcceptStep::Wait), None, None]);
  credit.arrived();
  assert_eq!(steps(&mut credit), [Some(AcceptStep::Take), Some(AcceptStep::Try), None]);
}
