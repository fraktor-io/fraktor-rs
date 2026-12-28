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

use super::{AskAwaiter, AwaiterPoll};

#[test]
fn a_first_poll_of_a_pending_ask_keeps_its_waker() {
  assert_eq!(AskAwaiter::Idle.poll(1), (AskAwaiter::Waiting(1), AwaiterPoll::Pending(None)));
}

#[test]
fn a_later_poll_replaces_the_kept_waker_and_hands_the_old_one_back() {
  assert_eq!(AskAwaiter::Waiting(1).poll(2), (AskAwaiter::Waiting(2), AwaiterPoll::Pending(Some(1))));
  assert_eq!(AskAwaiter::Waiting(1).poll(1), (AskAwaiter::Waiting(1), AwaiterPoll::Pending(Some(1))));
}

#[test]
fn a_poll_of_a_settled_ask_is_ready_and_keeps_nothing() {
  assert_eq!(AskAwaiter::<u8>::Settled.poll(1), (AskAwaiter::Settled, AwaiterPoll::Ready(1)));
}

#[test]
fn settling_wakes_the_waiting_task_once() {
  assert_eq!(AskAwaiter::Waiting(1).settle(), (AskAwaiter::Settled, Some(1)));
  assert_eq!(AskAwaiter::<u8>::Idle.settle(), (AskAwaiter::Settled, None));
  assert_eq!(AskAwaiter::<u8>::Settled.settle(), (AskAwaiter::Settled, None));
}

#[test]
fn dropping_the_future_releases_its_waker_and_leaves_a_settled_ask_settled() {
  assert_eq!(AskAwaiter::Waiting(1).release(), (AskAwaiter::Idle, Some(1)));
  assert_eq!(AskAwaiter::<u8>::Idle.release(), (AskAwaiter::Idle, None));
  assert_eq!(AskAwaiter::<u8>::Settled.release(), (AskAwaiter::Settled, None));
}

#[test]
fn a_poll_after_the_future_was_dropped_waits_again() {
  let (released, _) = AskAwaiter::Waiting(1).release();
  assert_eq!(released.poll(2), (AskAwaiter::Waiting(2), AwaiterPoll::Pending(None)));
}
