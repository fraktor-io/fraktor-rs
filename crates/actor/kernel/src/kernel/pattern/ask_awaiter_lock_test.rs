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

//! The waker of a task that awaits an ask is cloned, dropped and woken only
//! while the ask's lock is free (#2449): a waker's clone and drop are code
//! the ask does not own, and one that takes the ask's lock again would never
//! return if the ask held it.

use core::time::Duration;
use std::sync::{Arc as StdArc, Mutex};

use super::super::AskDeadline;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::{ChannelBoundary, LockProbe};
use crate::kernel::timing::timeout::Timeout;

#[test]
fn the_waker_of_an_awaiting_task_is_cloned_dropped_and_woken_outside_the_lock() {
  let mut system = ActorSystem::new("AskAwaiterLockSpec", Arc::new(ChannelBoundary::new()));
  let replier = StdArc::new(Mutex::new(None));
  let captured = StdArc::clone(&replier);
  let responder = system.function_ref("responder", move |sender: Option<&ActorRef>, _: Message| {
    *captured.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = sender.cloned();
  });
  let timeout = Duration::from_secs(60);
  let deadline = AskDeadline::from_timeout(Timeout::new(timeout), &responder, "&str", None);
  let handle = responder.start_ask_with("responder", deadline, |replier| responder.tell("question", replier));
  system.run_until_idle();
  let slot = Arc::clone(&handle.slot);
  let probe = LockProbe::new(move || slot.try_with(|_| ()).is_none());

  assert!(handle.poll_result(&probe.waker()).is_pending(), "the first poll keeps its waker");
  assert!(handle.poll_result(&probe.waker()).is_pending(), "a second poll replaces the first waker");
  handle.release_awaiter();
  assert!(handle.poll_result(&probe.waker()).is_pending(), "a poll after the release keeps a waker again");
  let sender = replier.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).clone();
  sender.expect("the responder kept the ask's sender").tell("reply", responder);
  assert!(handle.poll_result(&probe.waker()).is_ready(), "a poll of the settled ask keeps no waker");

  assert!(probe.calls() >= 12, "every path ran: {}", probe.calls());
  assert_eq!(probe.under_lock(), 0, "a waker was cloned, dropped or woken under the ask's lock");
  assert_eq!(StdArc::strong_count(&probe), 1, "the ask keeps no waker");
}
