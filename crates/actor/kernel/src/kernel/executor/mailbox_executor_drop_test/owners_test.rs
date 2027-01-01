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

//! The real owners in which values of the user wait: the parts of a mailbox, the queue of an actor
//! that has not started, the tasks of an execution context, the sends of a supervision decision, and
//! the cell of an actor.

use alloc::{boxed::Box, vec::Vec};
use core::{fmt, mem};
use std::sync::Mutex;

use fraktor_actor_domain::actor::Address;
use fraktor_actor_port::Runnable;
use serde::Deserialize;

use super::super::{fatal_end_test::executor_with, *};
use crate::kernel::{
  actor::{
    actor_path::{ActorPath, RootActorPath},
    actor_ref::next_actor_ref,
    scheduler::InlineTaskExecutor,
    supervision::FailureCause,
  },
  dispatch::{
    mailbox::{
      own_queue::{OwnConsumer, OwnQueue},
      MailboxCell, Next, Refused,
    },
    message_queue::{ClassifiedEnvelope, MessageQueue, UnboundedQueue, UnstartedQueue},
    pool::ExecutionContextExecutor,
    RestartCause, RunLimits,
  },
  execution_host::resume_panic,
  executor::{actor_cell::DeferredReply, cell::CellSetup, FunctionBoundary},
  sync::{SetOnce, SpinLockFactory},
};

/// Where values wait. The names are those of the model.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
pub(in super::super) enum Place {
  Incoming,
  Front,
  Buffer,
  Late,
  Start,
  Tasks,
  Sends,
  Stash,
  Failures,
  SystemStash,
  Discarded,
  Replies,
}

impl Place {
  /// How many values one put brings. A batch that goes ahead of the others has two.
  pub(in super::super) const fn values_per_put(self) -> usize {
    match self {
      | Self::Front => 2,
      | _ => 1,
    }
  }
}

/// The panic of whoever gets the first value.
pub(in super::super) type OwnPanics = Arc<dyn Fn() + Send + Sync>;

/// An owner of values that wait. Dropping it lets go of all of them.
pub(in super::super) trait Owner<V> {
  fn put(&mut self, values: Vec<V>);

  /// Comes to the state in which the owner ends.
  fn settle(&mut self) {}

  /// Hands the values on, one at a time. Whoever gets the first one keeps it and panics.
  fn hand_on(self: Box<Self>) {
    panic!("the model knows no such call for this owner")
  }
}

/// A value of the user that may be an error as well.
struct Kept<V>(V);

impl<V> fmt::Debug for Kept<V> {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("a value of the user")
  }
}

impl<V> fmt::Display for Kept<V> {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Debug::fmt(self, formatter)
  }
}

fn envelope(payload: impl Any + Send + Sync) -> Envelope {
  Envelope::without_recipient(Message::new(payload), ActorRef::ignore())
}

fn error<V: Send + Sync + 'static>(value: V) -> ActorError {
  ActorError::custom(Kept(value))
}

fn actor() -> ActorRef {
  let root = RootActorPath::new(Address::new("fraktor", "mailbox-executor-drop"));
  next_actor_ref(ActorPath::from_root(root), Arc::new(FunctionBoundary::ignoring()))
}

/// An owner at `place` that holds nothing yet.
pub(in super::super) fn owner<V: Send + Sync + 'static>(place: Place, own_panics: OwnPanics) -> Box<dyn Owner<V>> {
  match place {
    | Place::Incoming | Place::Front | Place::Buffer => Box::new(InOwnQueue::new(place)),
    | Place::Late => Box::new(LateSend::new(own_panics)),
    | Place::Start => Box::new(BeforeTheStart::new(own_panics)),
    | Place::Tasks => {
      Box::new(WaitingTasks(ExecutionContextExecutor::new(Arc::new(InlineTaskExecutor::new()), &SpinLockFactory)))
    },
    | Place::Sends => Box::new(Supervised { sends: SupervisionSends::in_order(Vec::new()), own_panics }),
    | Place::Stash | Place::Failures | Place::SystemStash | Place::Discarded | Place::Replies => {
      Box::new(InCell::new(place))
    },
  }
}

/// The two lists and the buffer of the queue that a mailbox has for itself.
struct InOwnQueue {
  place: Place,
  consumer: OwnConsumer,
  queue: OwnQueue,
}

impl InOwnQueue {
  fn new(place: Place) -> Self {
    let queue = OwnQueue::new(true);
    Self { place, consumer: queue.take_consumer().expect("the first caller gets the consumer"), queue }
  }
}

impl<V: Send + Sync + 'static> Owner<V> for InOwnQueue {
  fn put(&mut self, values: Vec<V>) {
    let mut envelopes: Vec<Envelope> = values.into_iter().map(envelope).collect();
    match self.place {
      | Place::Incoming => {
        assert!(envelopes.into_iter().all(|envelope| self.queue.enqueue(envelope).is_ok()), "the queue is open");
      },
      | Place::Front => assert!(self.queue.enqueue_first(envelopes).is_ok(), "the queue is open"),
      | _ => {
        // The dequeue takes the batch off its list and keeps all but the first in the buffer.
        envelopes.insert(0, envelope(()));
        assert!(self.queue.enqueue_first(envelopes).is_ok(), "the queue is open");
        assert!(self.consumer.dequeue().is_some_and(|first| first.message().is::<()>()), "the first one comes out");
      },
    }
  }
}

/// An actor that handles nothing.
struct Quiet;

impl MailboxCell for Quiet {
  type Env<'a> = ();

  fn invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, _envelope: Envelope) -> Next {
    Next::Continue
  }

  fn system_invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, _message: SystemMessage) {}
}

/// A queue of the user whose mailbox closes while a sender is inside. What other senders have put
/// there by then comes after the last drain, as the message of this sender does.
struct ClosesMeanwhile {
  mailbox: SetOnce<Weak<Mailbox<Quiet>>>,
  from_others: Mutex<Vec<Envelope>>,
  queued: Mutex<Vec<Envelope>>,
}

impl MessageQueue for ClosesMeanwhile {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    drop(self.mailbox.get().and_then(Weak::upgrade).expect("the sender holds the mailbox").close());
    let mut late = mem::take(&mut *self.from_others.lock().unwrap());
    late.push(envelope.into_envelope());
    self.queued.lock().unwrap().extend(late);
    Ok(())
  }

  fn dequeue(&self) -> Option<Envelope> {
    self.queued.lock().unwrap().pop()
  }

  fn has_messages(&self) -> bool {
    !self.queued.lock().unwrap().is_empty()
  }

  fn number_of_messages(&self) -> usize {
    self.queued.lock().unwrap().len()
  }

  fn drain(&self) -> Vec<Envelope> {
    mem::take(&mut *self.queued.lock().unwrap())
  }
}

/// A send that meets the close of its mailbox, and takes what came late.
struct LateSend {
  refused: Option<Refused>,
  mailbox: Arc<Mailbox<Quiet>>,
  queue: Arc<ClosesMeanwhile>,
}

impl LateSend {
  fn new(own_panics: OwnPanics) -> Self {
    let (from_others, queued) = Default::default();
    let queue = Arc::new(ClosesMeanwhile { mailbox: SetOnce::new(), from_others, queued });
    let shared: Arc<dyn MessageQueue> = Arc::<ClosesMeanwhile>::clone(&queue);
    let dead_letters = Arc::new(move |refused: Envelope, _| {
      mem::forget(refused);
      own_panics();
    });
    let limits = RunLimits::new(Throughput::new(1));
    let mailbox = Arc::new(Mailbox::for_actor(shared, limits, Weak::new(), dead_letters));
    drop(queue.mailbox.set(Box::new(Arc::downgrade(&mailbox))));
    Self { refused: None, mailbox, queue }
  }
}

impl<V: Send + Sync + 'static> Owner<V> for LateSend {
  fn put(&mut self, values: Vec<V>) {
    self.queue.from_others.lock().unwrap().extend(values.into_iter().map(envelope));
  }

  fn settle(&mut self) {
    let refused = self.mailbox.enqueue(envelope(())).expect_err("the mailbox has closed");
    assert!(matches!(refused, Refused::Late(_)), "the sender takes what came late");
    self.refused = Some(refused);
  }

  fn hand_on(mut self: Box<Self>) {
    Owner::<V>::settle(&mut *self);
    let refused = self.refused.take().expect("the sender has them");
    self.mailbox.route_refused_all(refused, &ActorRef::ignore());
  }
}

/// The queue of an actor that has not started, on a host that cannot block. What comes while its
/// guardian hands on what was kept waits apart.
struct BeforeTheStart {
  queue: UnstartedQueue,
  own_panics: OwnPanics,
}

impl BeforeTheStart {
  fn new(own_panics: OwnPanics) -> Self {
    let build = || Arc::from(Box::new(UnboundedQueue::new(&SpinLockFactory)) as Box<dyn MessageQueue>);
    let queue = UnstartedQueue::new(Box::new(build), &SpinLockFactory).without_blocking_host();
    assert!(queue.build(&ActorRef::ignore()).is_none(), "the factory makes the queue");
    Self { queue, own_panics }
  }
}

impl<V: Send + Sync + 'static> Owner<V> for BeforeTheStart {
  fn put(&mut self, values: Vec<V>) {
    values.into_iter().for_each(|value| self.queue.keep_late(envelope(value)));
  }

  fn hand_on(self: Box<Self>) {
    let keep_and_panic = |_: &dyn MessageQueue, kept: ClassifiedEnvelope| {
      mem::forget(kept.into_envelope());
      (self.own_panics)();
      Ok(())
    };
    // The report of the failed send ends the move.
    let moved = self.queue.move_kept(|| false, || false, keep_and_panic, || {}, |_| {}, |thrown| resume_panic(thrown));
    if let Err(thrown) = moved {
      resume_panic(thrown);
    }
  }
}

/// Tasks that wait for the outermost call of their caller.
struct WaitingTasks(ExecutionContextExecutor);

impl<V: Send + Sync + 'static> Owner<V> for WaitingTasks {
  fn put(&mut self, values: Vec<V>) {
    for value in values {
      self.0.keep_waiting(Runnable::new(move || drop(value)));
    }
  }
}

/// What a supervision decision sends to the children.
struct Supervised {
  sends: SupervisionSends,
  own_panics: OwnPanics,
}

impl<V: Send + Sync + 'static> Owner<V> for Supervised {
  fn put(&mut self, values: Vec<V>) {
    let before = mem::replace(&mut self.sends, SupervisionSends::in_order(Vec::new()));
    let added = values.into_iter().map(|value| {
      let own_panics = Arc::clone(&self.own_panics);
      let child = actor().with_system_route(Arc::from(Box::new(move |message: SystemMessage, _| {
        mem::forget(message);
        own_panics();
      }) as Box<dyn Fn(SystemMessage, ActorRef) + Send + Sync>));
      (child, SystemMessage::Recreate { cause: RestartCause::new(error(value)) })
    });
    self.sends = SupervisionSends::in_order(before.into_sends().into_iter().chain(added).collect());
  }

  fn hand_on(self: Box<Self>) {
    let strategy = SupervisorStrategy::default_strategy();
    let executor = executor_with("MailboxExecutorDrop", None, Arc::new(SpinLockFactory), strategy);
    executor.shared_arc().send_all(self.sends);
  }
}

/// What the cell of an actor keeps.
struct InCell {
  place: Place,
  cell: ActorCell,
}

impl InCell {
  fn new(place: Place) -> Self {
    let setup = CellSetup { capacities: (CapacityLimit::Unlimited, CapacityLimit::Unlimited), wrong_queue: None };
    Self { place, cell: ActorCell::pending(actor(), None, Props::empty(), setup, Arc::new(CellActivity::new())) }
  }
}

impl<V: Send + Sync + 'static> Owner<V> for InCell {
  fn put(&mut self, values: Vec<V>) {
    let Self { place, cell } = self;
    for value in values {
      match place {
        | Place::Stash => cell.stash_mut().push((0, envelope(value))),
        | Place::Failures => {
          let replaced = cell.local.record_child_failure(actor(), FailureCause::from_actor_error(error(value)));
          assert!(replaced.is_none(), "each child has failed once");
        },
        | Place::SystemStash => {
          cell.push_system_stash(SystemMessage::Recreate { cause: RestartCause::new(error(value)) });
        },
        | Place::Discarded => cell.local.discarded.push(Message::new(value)),
        | Place::Replies => {
          cell.local.deferred_replies.push(DeferredReply { reply_to: actor(), message: Message::new(value) });
        },
        | other => panic!("{other:?} is not in the cell"),
      }
    }
  }
}
