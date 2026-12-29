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

//! `TestDurableProducerQueue.scala`: a durable queue in memory that fails when the test wants it.

use std::{
  error::Error,
  fmt,
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, SupervisorStrategy},
  context::ActorContext,
  delivery::durable_producer_queue::{Command, State, StoreMessageSentAck},
};

/// `TestDurableProducerQueue.scala:54`: the queue ignores the timestamps of the commands.
pub(super) const TEST_TIMESTAMP: i64 = i64::MAX;

/// What the queue keeps when it, or its producer controller, starts again.
pub(super) type StateHolder<T> = Arc<Mutex<State<T>>>;

pub(super) fn state_holder<T>(state: State<T>) -> StateHolder<T> {
  Arc::new(Mutex::new(state))
}

#[derive(Debug)]
struct TestQueueFailure;

impl fmt::Display for TestQueueFailure {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("TestDurableProducerQueue failed")
  }
}

impl Error for TestQueueFailure {}

/// Answers after `delay`. A command for which `fail_when` is true fails the queue, which starts
/// again after `delay` with the state in `holder`.
pub(super) fn test_durable_producer_queue<T: Clone + Send + Sync + 'static>(
  delay: Duration,
  holder: StateHolder<T>,
  fail_when: impl Fn(&Command<T>) -> bool + Clone + Send + Sync + 'static,
) -> Behavior<Command<T>> {
  let queue = Behaviors::setup(move |_| {
    {
      let mut state = holder.lock().expect("state");
      *state = state.clone().cleanup_partial_chunked_messages();
    }
    let (holder, fail_when) = (Arc::clone(&holder), fail_when.clone());
    Behaviors::try_receive(move |ctx, command| on_command(ctx, command, delay, &holder, &fail_when))
  });
  let backoff = delay.max(Duration::from_millis(1));
  Behaviors::supervise(queue).on_failure_any(SupervisorStrategy::restart_with_backoff(backoff, backoff, 0.0))
}

fn on_command<T: Clone + Send + Sync + 'static>(
  ctx: &mut dyn ActorContext<Command<T>>,
  command: Command<T>,
  delay: Duration,
  holder: &StateHolder<T>,
  fail_when: &impl Fn(&Command<T>) -> bool,
) -> Result<Behavior<Command<T>>, ActorError> {
  let state = holder.lock().expect("state").clone();
  let expected = state.current_seq_nr;
  let stored = match &command {
    | Command::StoreMessageSent { sent, .. } => Some(sent.seq_nr),
    | Command::LoadState { .. } | Command::StoreMessageConfirmed { .. } => None,
  };
  let is_duplicate = stored.is_some_and(|seq_nr| seq_nr + 1 == expected);
  if stored.is_some_and(|seq_nr| seq_nr != expected) && !is_duplicate {
    // No reply, so the request times out.
    return Ok(Behaviors::unhandled());
  }
  if !is_duplicate && fail_when(&command) {
    return Err(TestQueueFailure.into());
  }
  match command {
    | Command::LoadState { reply_to } => reply(ctx, delay, &reply_to, state),
    | Command::StoreMessageSent { sent, reply_to } => {
      reply(ctx, delay, &reply_to, StoreMessageSentAck { stored_seq_nr: sent.seq_nr });
      if !is_duplicate {
        *holder.lock().expect("state") = state.add_message_sent(sent.with_timestamp_millis(TEST_TIMESTAMP));
      }
    },
    | Command::StoreMessageConfirmed { seq_nr, confirmation_qualifier, .. } => {
      *holder.lock().expect("state") = state.confirmed(seq_nr, confirmation_qualifier, TEST_TIMESTAMP);
    },
  }
  Ok(Behaviors::same())
}

fn reply<M: 'static, R: Clone + Send + Sync + 'static>(
  ctx: &mut dyn ActorContext<M>,
  delay: Duration,
  reply_to: &ActorRef<R>,
  message: R,
) {
  if delay.is_zero() {
    reply_to.tell(message);
  } else {
    ctx.schedule_once(delay, reply_to, message);
  }
}
