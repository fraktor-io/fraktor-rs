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

//! Unit tests for [`WriteState`](super::WriteState).

use crate::io::tcp::{ResumeVerdict, WriteProgress, WriteProgressError, WriteState, WriteVerdict};

fn pending(length: u64) -> WriteState {
  let mut state = WriteState::NEW;
  assert_eq!(state.begin(length), Ok(()));
  state
}

#[test]
fn an_element_is_finished_with_its_last_byte() {
  let mut state = pending(3);
  assert_eq!(
    [0, 2, 1].map(|taken| state.advance(taken)),
    [Ok(WriteProgress::Unfinished), Ok(WriteProgress::Unfinished), Ok(WriteProgress::Finished),]
  );
  assert!(!state.is_pending());
}

#[test]
fn more_bytes_than_are_left_change_nothing() {
  let mut state = pending(3);
  assert_eq!((state.advance(4), state), (Err(WriteProgressError), pending(3)));
  assert_eq!((state.begin(1), state), (Err(WriteProgressError), pending(3)));
}

#[test]
fn a_refusal_suspends_the_writing_until_it_is_resumed() {
  let mut state = pending(1);
  assert_eq!([(); 2].map(|()| state.offer(true)), [WriteVerdict::RefuseFull, WriteVerdict::RefuseSuspended]);
  assert_eq!(state.advance(1), Ok(WriteProgress::Finished));
  assert_eq!(state.offer(true), WriteVerdict::RefuseSuspended);
  assert_eq!((state.resume(), state.offer(true)), (ResumeVerdict::Resumed, WriteVerdict::Accept));
}

#[test]
fn a_refusal_suspends_nothing_without_resume_writing() {
  let mut state = pending(1);
  assert_eq!([(); 2].map(|()| state.offer(false)), [WriteVerdict::RefuseFull; 2]);
  assert_eq!(state.advance(1), Ok(WriteProgress::Finished));
  assert_eq!(state.offer(false), WriteVerdict::Accept);
}

#[test]
fn the_first_who_waits_hears_once_when_nothing_is_left() {
  let mut state = pending(2);
  assert_eq!([(); 2].map(|()| state.resume()), [ResumeVerdict::Later, ResumeVerdict::Refuse]);
  assert!(!state.wake_waiter());
  assert_eq!(state.advance(2), Ok(WriteProgress::Finished));
  assert_eq!([(); 2].map(|()| state.wake_waiter()), [true, false]);
}
