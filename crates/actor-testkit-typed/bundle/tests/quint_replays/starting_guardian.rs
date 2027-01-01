// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The guardian of a system that is starting, with several values whose `Drop` panics (#3915).
//!
//! An extension holds the constructor while two messages reach the guardian. Then it fails, which
//! stops the guardian, or it loads, and the behavior of the user panics as it starts.

use std::{
  convert::Infallible,
  result,
  sync::{
    mpsc::{self, Receiver, Sender},
    Arc, Mutex, PoisonError,
  },
  thread::{self, JoinHandle},
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    actor_system::{termination::TerminationFuture, ActorSystem as ClassicActorSystem},
    extension::ExtensionError,
    logging::{Error, LogEvent},
    supervision::ActorError,
    Actor, ActorContext as ClassicActorContext, Props as ClassicProps, Terminated,
  },
  event::EventClass,
  message::Message,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  adapter::typed::TypedActorRefOps,
  behavior::{Behavior, BehaviorInterceptor, Behaviors, PartialReceive, ReceiveTarget, Signal},
  context::ActorContext,
  extension::{Extension, ExtensionId, TypedExtensionsSetup},
};
use fraktor_testkit_typed::TestKitSettings;

use crate::{
  ending_typed_behavior::{setup_on, Ending, EndingBehavior, Shown},
  frail::{Frail, Journal},
  worker_pool::WorkerPool,
};

/// What an extension can keep of the system that loads it.
struct Handles {
  guardian: ActorRef<Frail>,
  end: TerminationFuture,
}

struct Loaded;

impl Extension for Loaded {}

/// An extension that loads, or fails, as the test says.
struct Held {
  /// Belongs to another system, so the end of the system that starts does not close it.
  listener: ClassicActorRef,
  loads: Sender<Handles>,
  verdicts: Mutex<Receiver<bool>>,
}

impl Held {
  /// Lets the listener hear of the end of the guardian, and of each `Error`.
  fn listen(&self, system: &ActorSystem<Infallible>) {
    let (classic, guardian) = (system.classic().downgrade(), system.guardian().to_classic());
    classic.watch(&self.listener, &guardian.expect("the cell of a real guardian"));
    let stream = classic.event_stream().expect("the system runs");
    let subscribed = stream.subscribe(Some(self.listener.clone()), EventClass::of::<Error>());
    assert!(subscribed, "the system publishes its errors");
  }
}

impl ExtensionId for Held {
  type Ext = Loaded;

  fn create_extension(&self, system: &ActorSystem<Infallible>) -> result::Result<Loaded, ExtensionError> {
    self.listen(system);
    let handles = Handles { guardian: system.guardian().unsafe_upcast(), end: system.when_terminated() };
    self.loads.send(handles).map_err(|_| ExtensionError::new("RuntimeException", "the test has gone"))?;
    let loads = self.verdicts.lock().unwrap_or_else(PoisonError::into_inner).recv().unwrap_or(false);
    loads.then_some(Loaded).ok_or_else(|| ExtensionError::new("RuntimeException", "the extension fails (expected)"))
  }
}

/// The interceptor that the guardian never gets.
struct Unmade;

impl BehaviorInterceptor<Frail> for Unmade {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<Frail>,
    message: Frail,
    target: &ReceiveTarget<'_, Frail>,
  ) -> result::Result<PartialReceive<Frail>, ActorError> {
    target.apply(ctx, message)
  }
}

/// The behavior that the user gives the system. It owns three values, and panics as it starts.
fn guardian(journal: &Arc<Journal>) -> Behavior<Frail> {
  let (on_start, on_message, on_signal) = (Frail::new(journal), Frail::new(journal), Frail::new(journal));
  let (started, journal) = (Arc::clone(journal), Arc::clone(journal));
  let handlers = Behaviors::receive_with_signal(
    move |_ctx: &mut dyn ActorContext<Frail>, _message| {
      on_message.touch();
      journal.note("guardian answered");
      Behaviors::same()
    },
    move |_ctx, _signal: &Signal| {
      on_signal.touch();
      Behaviors::unhandled()
    },
  );
  let interceptor = move || -> Unmade {
    on_start.touch();
    started.note("guardian started");
    panic!("the guardian panics as it starts (expected)")
  };
  Behaviors::intercept(interceptor, handlers)
}

/// An actor of another system.
struct Neighbor(Arc<Journal>);

impl Actor for Neighbor {
  fn receive(&mut self, _context: &mut ClassicActorContext<'_>, _message: Message) -> result::Result<(), ActorError> {
    self.0.note("neighbor answered");
    Ok(())
  }
}

/// Makes a listener that notes the end of the guardian, and each `Error` that tells of the drop of
/// a value.
///
/// It lives in the other system. `/system` watches the guardian too, and may hear of the end before
/// the other watchers do (`ActorRefProvider.scala:624,346-352`, `DeathWatch.scala:157-158`). It then
/// stops, and closes each function reference below it.
fn listener_of(neighbors: &mut ClassicActorSystem, journal: &Arc<Journal>) -> ClassicActorRef {
  let journal = Arc::clone(journal);
  neighbors.function_ref("listener", move |_: Option<&ClassicActorRef>, message: Message| {
    if message.is::<Terminated>() {
      journal.note("watcher told");
    } else if message
      .downcast_ref::<Error>()
      .and_then(LogEvent::message)
      .is_some_and(|text| text.contains(Frail::PANIC))
    {
      journal.note("error");
    }
  })
}

/// A system that is starting, and another one on the same worker threads.
pub(crate) struct StartingGuardian {
  pool: WorkerPool,
  journal: Arc<Journal>,
  neighbors: ClassicActorSystem,
  neighbor: ClassicActorRef,
  verdicts: Sender<bool>,
  constructor: Option<JoinHandle<result::Result<ActorSystem<Frail>, ExtensionError>>>,
  /// Stays until the end has shown, because a system whose last handle goes stops its guardian.
  system: Option<ActorSystem<Frail>>,
  end: TerminationFuture,
  ending: Ending,
}

impl StartingGuardian {
  /// Returns once the guardian holds two messages back.
  pub(crate) fn start(ending: Ending) -> Self {
    let (pool, journal) = (WorkerPool::new_open(WorkerPool::thread_pool_factory()), Arc::new(Journal::default()));
    let boundary = Arc::new(ChannelBoundary::new());
    let mut neighbors = ClassicActorSystem::with_setup("Neighbors", boundary, setup_on(&pool));
    let of_neighbor = Arc::clone(&journal);
    let neighbor = neighbors.actor_of(ClassicProps::new(move || Neighbor(Arc::clone(&of_neighbor))));
    let (loading, loads) = mpsc::channel();
    let (verdicts, held) = mpsc::channel();
    let extension =
      Held { listener: listener_of(&mut neighbors, &journal), loads: loading, verdicts: Mutex::new(held) };
    let setup = setup_on(&pool).with_setup(TypedExtensionsSetup::new().with_library_extension(extension));
    let behavior = guardian(&journal);
    let constructor = thread::spawn(move || {
      ActorSystem::try_with_setup(behavior, "StartingGuardian", Arc::new(ChannelBoundary::new()), setup)
    });
    let handles = loads.recv_timeout(Self::limit()).expect("the constructor comes to the extension");
    for _ in 0..2 {
      handles.guardian.tell(Frail::new(&journal));
    }
    EndingBehavior::rest(&pool);
    let (constructor, end) = (Some(constructor), handles.end);
    Self { pool, journal, neighbors, neighbor, verdicts, constructor, system: None, end, ending }
  }

  fn limit() -> Duration {
    TestKitSettings::new().dilated(Duration::from_secs(10))
  }

  /// Lets the start go on, and waits for the end of the system.
  pub(crate) fn end(&mut self) {
    self.journal.arm();
    self.go_on(self.ending == Ending::Fail);
    let deadline = Instant::now() + Self::limit();
    while !self.end.is_completed() && Instant::now() < deadline {
      EndingBehavior::rest(&self.pool);
      thread::yield_now();
    }
    EndingBehavior::rest(&self.pool);
    let starts = self.journal.count("guardian started");
    assert_eq!(starts, usize::from(self.ending == Ending::Fail), "only a system that has started runs its guardian");
  }

  /// Gives the extension its verdict, and waits for the constructor.
  fn go_on(&mut self, loads: bool) {
    let Some(constructor) = self.constructor.take() else { return };
    self.verdicts.send(loads).expect("the extension waits for its verdict");
    self.system = constructor.join().expect("the constructor returns").ok();
    assert_eq!(self.system.is_some(), loads, "a system starts with its extension");
  }

  /// What the end has shown so far. The parent of a guardian answers its end with the end of the
  /// system.
  pub(crate) fn shown(&self) -> Shown {
    Shown {
      dropped: self.journal.dropped(),
      errors: self.journal.count("error"),
      callback_ran: false,
      parent_told: self.end.is_completed(),
      watcher_told: self.journal.count("watcher told") > 0,
      next_runs: self.journal.count("guardian answered") > 0,
      others_run: self.others_run(),
    }
  }

  /// Returns whether the other system on the same worker threads still runs.
  fn others_run(&self) -> bool {
    let answers = self.journal.count("neighbor answered");
    self.neighbor.tell((), self.neighbor.no_sender());
    EndingBehavior::rest(&self.pool);
    self.journal.count("neighbor answered") > answers && !self.neighbors.is_terminated()
  }
}

impl Drop for StartingGuardian {
  /// The end of the test is not the end that it tests.
  fn drop(&mut self) {
    self.journal.disarm();
    self.go_on(false);
  }
}
