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

//! An actor system that runs only when the replay says so, on an execution host that draws the
//! numbers of the replay.

use std::{
  any::Any,
  cell::{Cell, RefCell},
  collections::VecDeque,
  fmt::Debug,
  mem::take,
  panic::{catch_unwind, resume_unwind, AssertUnwindSafe},
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{executor::ShardBoundary, message::Envelope};
use fraktor_actor_port::{define_execution_host, ExecutionHost, PanicPayload};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
};

thread_local! {
  static NEXT: Cell<u64> = const { Cell::new(0) };
  static DRAWS: RefCell<Vec<u64>> = const { RefCell::new(Vec::new()) };
}

struct Host;

impl ExecutionHost for Host {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    catch_unwind(AssertUnwindSafe(body))
  }

  fn resume(&self, payload: Box<dyn Any + Send>) -> ! {
    resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    None
  }

  fn random_u64(&self) -> u64 {
    let next = NEXT.get();
    NEXT.set(next + 2);
    DRAWS.with_borrow_mut(|draws| draws.push(next));
    next
  }
}

define_execution_host!(Host);

/// The numbers ascend from zero again.
pub(crate) fn restart_draws() {
  NEXT.set(0);
  DRAWS.take();
}

/// Makes every following number even or odd, as `parity` is.
pub(crate) fn script_draws(parity: u64) {
  NEXT.set(NEXT.get().next_multiple_of(2) + parity);
}

/// The numbers since the last call.
pub(crate) fn take_draws() -> Vec<u64> {
  DRAWS.with_borrow_mut(take)
}

pub(crate) type Shared<T> = Arc<Mutex<T>>;

/// What `shared` has collected since the last call.
pub(crate) fn drain<T>(shared: &Shared<Vec<T>>) -> Vec<T> {
  take(&mut *shared.lock().expect("a list"))
}

/// The mailbox of the system, and a clock that the replay moves.
#[derive(Default)]
struct Boundary {
  envelopes: Mutex<VecDeque<Envelope>>,
  now: Mutex<Duration>,
}

impl ShardBoundary for Boundary {
  fn post(&self, envelope: Envelope) {
    self.envelopes.lock().expect("envelopes").push_back(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.envelopes.lock().expect("envelopes").pop_front()
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    self.poll()
  }

  fn has_pending(&self) -> bool {
    !self.envelopes.lock().expect("envelopes").is_empty()
  }

  fn close(&self) {}

  fn monotonic_time(&self) -> Option<Duration> {
    Some(*self.now.lock().expect("clock"))
  }
}

type Run = Box<dyn FnOnce(&mut dyn ActorContext<Order>) + Send>;

/// What the guardian does next.
#[derive(Clone)]
pub(crate) struct Order(Shared<Option<Run>>);

impl Order {
  pub(crate) fn new(run: impl FnOnce(&mut dyn ActorContext<Self>) + Send + 'static) -> Self {
    Self(Arc::new(Mutex::new(Some(Box::new(run)))))
  }
}

pub(crate) struct Stage {
  pub(crate) system: ActorSystem<Order>,
  boundary: Arc<Boundary>,
}

impl Stage {
  pub(crate) fn new(name: &str) -> Self {
    let boundary = Arc::new(Boundary::default());
    let guardian = Behaviors::receive(|ctx, Order(run)| {
      let run = run.lock().expect("an order").take();
      run.expect("an order runs once")(ctx);
      Behaviors::same()
    });
    Self { system: ActorSystem::new(guardian, name, boundary.clone()), boundary }
  }

  pub(crate) fn settle(&mut self) {
    self.system.run_until_idle();
  }

  pub(crate) fn pass_time(&self, duration: Duration) {
    *self.boundary.now.lock().expect("clock") += duration;
  }

  /// Runs `body` in the guardian, and returns its result when the system is idle.
  pub(crate) fn run<R: Send + 'static>(
    &mut self,
    body: impl FnOnce(&mut dyn ActorContext<Order>) -> R + Send + 'static,
  ) -> R {
    let result = Arc::new(Mutex::new(None));
    let written = Arc::clone(&result);
    self.system.tell(Order::new(move |ctx| *written.lock().expect("a result") = Some(body(ctx))));
    self.settle();
    let result = result.lock().expect("a result").take();
    result.expect("the guardian runs")
  }

  pub(crate) fn spawn<T: Send + 'static>(&mut self, behavior: Behavior<T>) -> ActorRef<T> {
    self.run(move |ctx| ctx.spawn_anonymous(behavior))
  }

  /// Spawns an actor that keeps every message in the list.
  pub(crate) fn inbox<T: Send + 'static>(&mut self) -> (ActorRef<T>, Shared<Vec<T>>) {
    let messages = Shared::<Vec<T>>::default();
    let kept = Arc::clone(&messages);
    let inbox = self.spawn(Behaviors::receive_message(move |message| {
      kept.lock().expect("a list").push(message);
      Behaviors::same()
    }));
    (inbox, messages)
  }
}

/// The text of `value` between `name` and the next separator.
pub(crate) fn field<'a>(text: &'a str, name: &str) -> &'a str {
  let start = text.find(name).unwrap_or_else(|| panic!("no `{name}` in {text}")) + name.len();
  text[start..].split([',', ' ', ')', '}']).next().expect("a value").trim_matches('"')
}

/// The debug text of a message whose parts are private.
pub(crate) fn text(message: &impl Debug) -> String {
  format!("{message:?}")
}
