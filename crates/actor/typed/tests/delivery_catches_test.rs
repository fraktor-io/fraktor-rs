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

//! How often a typed actor asks the execution host to catch a panic while it
//! handles one message (#101).
//!
//! Not a port of a Pekko case. The `catch` of `ActorAdapter.handleMessage` costs
//! nothing until something is thrown (`ActorAdapter.scala:129-148`), but a catch of
//! the host costs a frame for every message. The host here counts them, and the
//! system runs on the thread of the test, so a count is always the same.

use std::{
  cell::Cell,
  collections::VecDeque,
  panic::{self, AssertUnwindSafe},
  sync::{mpsc, Arc, Mutex},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    supervision::ActorError, Actor, ActorContext as ClassicActorContext, ClassicActorSystemProvider,
    Props as ClassicProps,
  },
  executor::ShardBoundary,
  message::{Envelope, Message},
};
use fraktor_actor_port::{define_execution_host, ExecutionHost, PanicPayload};
use fraktor_actor_typed::{
  actor_system::ActorSystem,
  adapter::typed::TypedActorContextOps,
  behavior::{Behavior, Behaviors, SupervisorStrategy},
  context::ActorContext,
};

thread_local! {
  static CATCHES: Cell<usize> = const { Cell::new(0) };
}

struct CountingHost;

impl ExecutionHost for CountingHost {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    CATCHES.set(CATCHES.get() + 1);
    panic::catch_unwind(AssertUnwindSafe(body))
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    panic::resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    None
  }

  fn random_u64(&self) -> u64 {
    0
  }
}

define_execution_host!(CountingHost);

#[derive(Default)]
struct Boundary {
  queue: Mutex<(bool, VecDeque<Envelope>)>,
}

impl ShardBoundary for Boundary {
  fn post(&self, envelope: Envelope) {
    let mut queue = self.queue.lock().unwrap();
    if !queue.0 {
      queue.1.push_back(envelope);
    }
  }

  fn poll(&self) -> Option<Envelope> {
    self.queue.lock().unwrap().1.pop_front()
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    self.poll()
  }

  fn has_pending(&self) -> bool {
    !self.queue.lock().unwrap().1.is_empty()
  }

  fn close(&self) {
    self.queue.lock().unwrap().0 = true;
  }

  fn is_closed(&self) -> bool {
    self.queue.lock().unwrap().0
  }
}

struct Sink;

impl Actor for Sink {
  fn receive(&mut self, _context: &mut ClassicActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// Returns how often one more message in a run makes the host catch.
fn catches_of_a_message(system: &mut ActorSystem<()>, tell: &dyn Fn()) -> usize {
  let mut catches_of = |messages: usize| {
    (0..messages).for_each(|_| tell());
    let before = CATCHES.get();
    system.classic_system_mut().run_until_idle();
    CATCHES.get() - before
  };
  let one = catches_of(1);
  catches_of(2) - one
}

/// Returns the catches of a message told to an actor of `behavior`, and those of
/// one that a message adapter of the actor adapts.
fn catches_of_typed(behavior: Behavior<u32>) -> (usize, usize) {
  let (send, spawned) = mpsc::channel();
  let guardian = Behaviors::setup(move |context: &mut dyn ActorContext<()>| {
    let (send, behavior) = (send.clone(), behavior.clone());
    context.spawn_anonymous(Behaviors::setup(move |context: &mut dyn ActorContext<u32>| {
      send.send((context.self_ref(), context.message_adapter(|message: u8| u32::from(message)))).unwrap();
      behavior.clone()
    }));
    Behaviors::empty()
  });
  let mut system = ActorSystem::new(guardian, "delivery-catches", Arc::new(Boundary::default()));
  system.classic_system_mut().run_until_idle();
  let (child, adapter) = spawned.try_recv().expect("the actor has started");
  (catches_of_a_message(&mut system, &|| child.tell(1)), catches_of_a_message(&mut system, &|| adapter.tell(1)))
}

fn same() -> Behavior<u32> {
  Behaviors::receive_message(|_| Behaviors::same())
}

#[test]
fn a_typed_delivery_catches_once_and_a_supervisor_once_more() {
  let (send, spawned) = mpsc::channel();
  let guardian = Behaviors::setup(move |context: &mut dyn ActorContext<()>| {
    let classic = context.to_classic(|classic| classic.actor_of_anonymous(ClassicProps::new(|| Sink)));
    send.send(classic.expect("a running actor has a classic context")).unwrap();
    Behaviors::empty()
  });
  let mut system = ActorSystem::new(guardian, "classic-catches", Arc::new(Boundary::default()));
  system.classic_system_mut().run_until_idle();
  let classic = spawned.try_recv().expect("the guardian has spawned the actor");
  assert_eq!(catches_of_a_message(&mut system, &|| classic.tell(1_u32, classic.no_sender())), 0, "a classic actor");

  // One catch covers the adapter and the handler, which Pekko's `withSafelyAdapted`
  // and `handleMessage` guard one after the other (`ActorAdapter.scala:202-222`).
  assert_eq!(catches_of_typed(same()), (1, 1), "told and adapted");
  let supervised = Behaviors::supervise(same()).on_failure_any(SupervisorStrategy::resume());
  assert_eq!(catches_of_typed(supervised), (2, 2), "told and adapted, supervised");
}
