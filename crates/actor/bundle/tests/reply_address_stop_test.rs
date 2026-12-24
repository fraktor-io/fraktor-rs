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

use core::time::Duration;
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use fraktor_actor_kernel::kernel::actor::error::ActorKilledException;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::actor::Status;
use fraktor_actor_kernel::kernel::actor::Terminated;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::AskError;
use fraktor_actor_kernel::kernel::routing::router_config::PoolKind;
use fraktor_actor_kernel::kernel::routing::router_config::RouterConfig;
use fraktor_actor_kernel::kernel::routing::{management::AddRoutee, Routee};
use fraktor_actor_port::Clock;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
#[derive(Clone, Copy)]
enum StopVia {
  System,
  Context,
}

struct StopReply(ActorRef);

#[derive(Default)]
struct Observed {
  replier: Option<ActorRef>,
  notices: Vec<Terminated>,
}

struct WatchingResponder(Arc<Mutex<Observed>>);

impl Actor for WatchingResponder {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(StopReply(replier)) = message.downcast_ref::<StopReply>() {
      context.stop(replier);
    } else if let Some(notice) = message.downcast_ref::<Terminated>() {
      self.0.lock().unwrap().notices.push(notice.clone());
    } else {
      let replier = context.sender();
      context.watch(&replier);
      self.0.lock().unwrap().replier = Some(replier);
    };
    Ok(())
  }
}

#[derive(Default)]
struct ManualClock(Mutex<Duration>);

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    *self.0.lock().unwrap()
  }
}

struct Fixture {
  system: ActorSystem,
  responder: ActorRef,
  asker: ActorRef,
  observed: Arc<Mutex<Observed>>,
  replies: Arc<Mutex<Vec<Message>>>,
}

impl Fixture {
  fn new() -> Self {
    Self::with_setup(ActorSystemSetup::empty())
  }

  fn with_setup(setup: ActorSystemSetup) -> Self {
    let mut system = ActorSystem::with_setup("ReplyAddressStop", Arc::new(ChannelBoundary::new()), setup);
    let observed = Arc::new(Mutex::new(Observed::default()));
    let responder = system.actor_of({
      let observed = observed.clone();
      Props::new(move || WatchingResponder(observed.clone()))
    });
    let replies = Arc::new(Mutex::new(Vec::new()));
    let asker = system.function_ref("asker", {
      let replies = replies.clone();
      move |_, message| replies.lock().unwrap().push(message)
    });
    Self { system, responder, asker, observed, replies }
  }

  fn replier(&mut self) -> ActorRef {
    self.system.run_until_idle();
    let mut observed = self.observed.lock().unwrap();
    assert!(observed.notices.is_empty(), "the pending reply address can be watched");
    observed.replier.take().expect("the responder received the question")
  }

  fn stop(&mut self, via: StopVia, replier: &ActorRef) {
    match via {
      | StopVia::System => self.system.stop(replier),
      | StopVia::Context => self.responder.tell(StopReply(replier.clone()), self.system.dead_letters()),
    }
    self.system.run_until_idle();
  }

  fn assert_stopped_once(&self, replier: &ActorRef) {
    assert!(!self.system.is_terminated());
    let replies = self.replies.lock().unwrap();
    assert_eq!(replies.len(), 1, "the asker receives one failure");
    let cause = replies[0].downcast_ref::<Status>().and_then(Status::cause).expect("a failed status");
    let stopped = cause.downcast_ref::<ActorKilledException>().expect("ActorKilledException");
    assert_eq!(stopped.message(), "Stopped");

    let observed = self.observed.lock().unwrap();
    assert_eq!(observed.notices.len(), 1, "the watcher receives one Terminated");
    let notice = &observed.notices[0];
    assert_eq!(notice.target(), replier);
    assert!(notice.existence_confirmed());
    assert!(!notice.address_terminated());
  }
}

fn check_ask_stop(via: StopVia) {
  let mut fixture = Fixture::new();
  let future = fixture.responder.ask("question");
  future.pipe_to(fixture.asker.clone());
  let replier = fixture.replier();
  assert!(!future.is_completed());

  fixture.stop(via, &replier);
  fixture.assert_stopped_once(&replier);
  let result = future.try_await_result(Duration::ZERO);
  let Err(AskError::Failed(cause)) = result else {
    panic!("expected the stopped ask to fail, got {result:?}");
  };
  let stopped = cause.downcast_ref::<ActorKilledException>().expect("ActorKilledException");
  assert_eq!(stopped.message(), "Stopped");

  replier.tell("late reply", fixture.responder.clone());
  fixture.stop(via, &replier);
  fixture.assert_stopped_once(&replier);
}

fn check_scatter_gather_stop(via: StopVia) {
  let clock = Arc::new(ManualClock::default());
  let mut fixture = Fixture::with_setup(ActorSystemSetup::empty().with_setup(ClockSetup::new(clock.clone())));
  let within = Duration::from_secs(5);
  let pool = fixture
    .system
    .actor_of(Props::empty().with_router(RouterConfig::new(PoolKind::ScatterGatherFirstCompleted { within }, 0)));
  pool.tell(AddRoutee::new(Routee::ActorRef(fixture.responder.clone())), fixture.asker.clone());
  fixture.system.run_until_idle();
  pool.tell("question", fixture.asker.clone());
  let replier = fixture.replier();

  fixture.stop(via, &replier);
  fixture.assert_stopped_once(&replier);

  replier.tell("late reply", fixture.responder.clone());
  *clock.0.lock().unwrap() = within + Duration::from_secs(1);
  fixture.stop(via, &replier);
  fixture.assert_stopped_once(&replier);
}

#[test]
fn system_stop_fails_the_ask_once() {
  check_ask_stop(StopVia::System);
}

#[test]
fn context_stop_fails_the_ask_once() {
  check_ask_stop(StopVia::Context);
}

#[test]
fn system_stop_fails_the_scatter_gather_once() {
  check_scatter_gather_stop(StopVia::System);
}

#[test]
fn context_stop_fails_the_scatter_gather_once() {
  check_scatter_gather_stop(StopVia::Context);
}
