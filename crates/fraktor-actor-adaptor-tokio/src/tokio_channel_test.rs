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

//! Unit tests for [`TokioChannel`](super::TokioChannel) beyond the port's
//! contract.

use crate::tests::dilated;
use core::time::Duration;

use fraktor_actor_port::Transport;

use super::TokioChannel;

mod tokio_channel_wait_mbt_test;

#[test]
fn a_post_raises_the_wake_signal() {
  let channel = TokioChannel::<u32>::new();
  let signal = channel.wake_signal();

  assert!(!signal.wait(dilated(Duration::from_millis(1))), "a new channel's signal is not raised");
  channel.post(7);
  assert!(signal.wait(dilated(Duration::from_millis(1))), "the post raised the signal");
}

#[test]
fn a_post_to_a_closed_channel_does_not_raise_the_wake_signal() {
  let channel = TokioChannel::<u32>::new();
  let signal = channel.wake_signal();

  channel.close();
  channel.post(7);
  assert!(!signal.wait(dilated(Duration::from_millis(1))));
  assert!(!channel.has_pending());
}

#[test]
fn a_poll_within_the_longest_max_takes_a_waiting_value_at_once() {
  let channel = TokioChannel::<u32>::new();

  channel.post(7);
  assert_eq!(channel.poll_within(Duration::MAX), Some(7));
}
