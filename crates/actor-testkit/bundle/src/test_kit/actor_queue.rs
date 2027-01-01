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

//! The queue in which the test actor leaves the messages a test expects.

use std::collections::VecDeque;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::Mutex;
use std::sync::MutexGuard;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_ref::WeakActorRef;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_actor_kernel::kernel::message::Message;

use crate::test_kit::ReceivedMessage;

#[cfg(test)]
#[path = "actor_queue_test.rs"]
mod tests;

/// The messages the test actor has observed, shared between the actor and
/// the test thread that waits for them.
///
/// Mirrors the `LinkedBlockingDeque` that Pekko's `TestKitBase` hands to its
/// `TestActor`: the actor appends with `offerLast`, the waiting methods take
/// with `pollFirst`, `receiveWhile` returns a message with `offerFirst`, and
/// `TestActor.postStop` reads the whole queue without emptying it. The queue
/// outlives every incarnation of the actor, as the deque outlives a restart
/// of the `TestActor`.
use core::mem;
pub(crate) struct TestActorQueue {
  state: Mutex<QueueState>,
  started: AtomicBool,
}

impl TestActorQueue {
  pub(crate) fn new() -> Self {
    Self {
      state: Mutex::new(QueueState { messages: DropOneByOne::default(), stopped: None, taken_before_stop: false }),
      started: AtomicBool::new(false),
    }
  }

  /// Records that an incarnation of the test actor has started.
  ///
  /// A restarted incarnation starts with the queue in use again, so a message
  /// put back from then on stays out of dead letters.
  pub(crate) fn mark_started(&self) {
    self.lock().stopped = None;
    self.started.store(true, Ordering::Release);
  }

  /// Returns whether the test actor has started, which `TestKitBase` waits
  /// for as Pekko's `testActor` waits for `RepointableRef.isStarted`.
  pub(crate) fn has_started(&self) -> bool {
    self.started.load(Ordering::Acquire)
  }

  /// Appends `message` from `sender`, as `queue.offerLast(RealMessage(x,
  /// sender()))` does.
  pub(crate) fn push(&self, sender: ActorRef, message: Message) {
    self.lock().messages.push_back(ReceivedMessage::new(message, sender));
  }

  /// Returns whether a message is queued.
  pub(crate) fn has_messages(&self) -> bool {
    !self.lock().messages.is_empty()
  }

  /// Takes the oldest queued message.
  ///
  /// Remembers whether it was taken before the actor stopped, so `put_back`
  /// knows whether dead letters have already seen it.
  pub(crate) fn take_next(&self) -> DropOneByOne<Option<ReceivedMessage>> {
    let mut state = self.lock();
    let taken = state.messages.pop_front();
    state.taken_before_stop = taken.is_some() && state.stopped.is_none();
    DropOneByOne(taken)
  }

  /// Puts `received` back at the head of the queue, so the next wait takes it
  /// first. When the actor stopped while the message was out of the queue,
  /// sends it to dead letters too, as `post_stop` would have done had it found
  /// the message queued. A message taken after the stop has already reached
  /// dead letters through `post_stop` and is not sent again.
  ///
  /// Mirrors the `queue.offerFirst(lastMessage)` with which Pekko's
  /// `receiveWhile` returns the message that ended it.
  pub(crate) fn put_back(&self, received: ReceivedMessage) {
    let stopped = {
      let mut state = self.lock();
      state.messages.push_front(received.clone());
      let taken_before_stop = mem::take(&mut state.taken_before_stop);
      state.stopped.clone().filter(|_| taken_before_stop)
    };
    if let Some(stopped) = stopped {
      stopped.send(received.message().clone(), received.sender().clone());
    }
  }

  /// Sends every queued message to `dead_letters` as a `DeadLetter` addressed
  /// to `self_ref`, keeping the queue as it is.
  ///
  /// Mirrors `TestActor.postStop`, which tells `deadLetters` a
  /// `DeadLetter(m.msg, m.sender, self)` for each element of the queue, with
  /// `m.sender` as the sender. The actor runs it before its watchers are told
  /// that it has stopped, as `FaultHandling.finishTerminate` does.
  pub(crate) fn post_stop(&self, self_ref: &ActorRef, dead_letters: ActorRef) {
    let stopped = Stopped { self_ref: self_ref.downgrade(), dead_letters };
    let queued: Vec<ReceivedMessage> = {
      let mut state = self.lock();
      state.stopped = Some(stopped.clone());
      state.messages.iter().cloned().collect()
    };
    for received in queued {
      stopped.send(received.message().clone(), received.sender().clone());
    }
  }

  fn lock(&self) -> MutexGuard<'_, QueueState> {
    self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
  }
}

/// The queued messages, and where a message put back goes once the actor has
/// stopped.
///
/// `taken_before_stop` covers the one message the test thread holds between
/// `take_next` and `put_back`.
///
/// The drop of a message may panic, so the messages go one by one with the
/// queue.
struct QueueState {
  messages: DropOneByOne<VecDeque<ReceivedMessage>>,
  stopped: Option<Stopped>,
  taken_before_stop: bool,
}

/// Where the messages of a stopped test actor go.
#[derive(Clone)]
struct Stopped {
  self_ref: WeakActorRef,
  dead_letters: ActorRef,
}

impl Stopped {
  /// Sends `message` to dead letters as a `DeadLetter` addressed to the
  /// stopped actor, with `sender` as the sender.
  fn send(&self, message: Message, sender: ActorRef) {
    let Some(recipient) = self.self_ref.upgrade() else {
      return;
    };
    self.dead_letters.tell(DeadLetter::from_message(message, sender.clone(), recipient), sender);
  }
}
