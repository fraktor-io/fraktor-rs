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
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::actor::Status;
use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::AskError;
use fraktor_actor_kernel::kernel::routing::router_config::PoolKind;
use fraktor_actor_kernel::kernel::routing::router_config::RouterConfig;
use fraktor_actor_kernel::kernel::routing::{
  scatter_gather::ScatterGatherFirstCompletedRoutingLogic, AskTimeoutError, Broadcast, Routee, Router, RoutingLogic,
  TimeoutError,
};
use fraktor_actor_port::Clock;

use core::hint;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const WITHIN: Duration = Duration::from_secs(1);

#[derive(Default)]
struct ManualClock(Mutex<Duration>);

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    *self.0.lock().unwrap()
  }
}

fn system(name: &str) -> ActorSystem {
  ActorSystem::new(name, Arc::new(ChannelBoundary::new()))
}

fn system_with_clock(name: &str, clock: Arc<ManualClock>) -> ActorSystem {
  ActorSystem::with_setup(
    name,
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty().with_setup(ClockSetup::new(clock)),
  )
}

#[test]
fn standalone_router_uses_its_system_clock_and_distinguishes_the_two_timeout_types() {
  let clock = Arc::new(ManualClock::default());
  let mut system = system_with_clock("StandaloneScatterGather", clock.clone());
  let dead_letters = system.dead_letters();
  let replies = Arc::new(Mutex::new(Vec::new()));
  let probe = system.function_ref("probe", {
    let replies = replies.clone();
    move |_, message| replies.lock().unwrap().push(message)
  });
  let logic = Arc::new(ScatterGatherFirstCompletedRoutingLogic::new(WITHIN));
  assert_eq!(logic.within(), WITHIN);
  let empty = Router::new(logic.clone(), Vec::new());

  empty.route(Message::new(Broadcast::new("ignored")), probe.clone(), &dead_letters);
  assert!(replies.lock().unwrap().is_empty(), "broadcast to an empty router is silent");
  empty.route(Message::new("empty"), probe.clone(), &dead_letters);
  {
    let replies = replies.lock().unwrap();
    assert_eq!(replies.len(), 1);
    let cause = replies[0].downcast_ref::<Status>().and_then(Status::cause).unwrap();
    assert_eq!(cause.downcast_ref::<TimeoutError>().unwrap().message(), "Timeout due to no routees");
  }

  let silent = system.function_ref("silent", |_, _| {});
  let full = Router::new(logic, vec![Routee::ActorRef(silent)]);
  full.route(Message::new("work"), probe, &dead_letters);
  assert_eq!(replies.lock().unwrap().len(), 1);
  *clock.0.lock().unwrap() = WITHIN;
  system.run_until_idle();
  let replies = replies.lock().unwrap();
  assert_eq!(replies.len(), 2);
  let cause = replies[1].downcast_ref::<Status>().and_then(Status::cause).unwrap();
  assert!(cause.is::<AskTimeoutError>());
}

#[test]
fn classic_ask_exposes_the_two_distinct_concrete_causes() {
  let clock = Arc::new(ManualClock::default());
  let mut system = system_with_clock("ScatterGatherAsk", clock.clone());
  let props = |nr_of_instances| {
    Props::empty()
      .with_router(RouterConfig::new(PoolKind::ScatterGatherFirstCompleted { within: WITHIN }, nr_of_instances))
  };
  let empty_router = system.actor_of(props(0));
  let nonempty_router = system.actor_of(props(1));
  system.run_until_idle();
  let empty = empty_router.ask("empty");
  let nonempty = nonempty_router.ask("nonempty");
  assert!(matches!(empty.try_await_result(Duration::ZERO), Err(AskError::Failed(cause)) if cause.is::<TimeoutError>()));
  assert!(!nonempty.is_completed());
  *clock.0.lock().unwrap() = WITHIN;
  system.run_until_idle();
  assert!(
    matches!(nonempty.try_await_result(Duration::ZERO), Err(AskError::Failed(cause)) if cause.is::<AskTimeoutError>())
  );
}

struct ReenterOnDrop {
  router: ActorRef,
  dead_letters: ActorRef,
  entered: Arc<AtomicBool>,
}

impl Drop for ReenterOnDrop {
  fn drop(&mut self) {
    self.router.tell("re-enter routing", self.dead_letters.clone());
    self.entered.store(true, Ordering::Release);
  }
}

#[test]
fn timeout_releases_the_original_sender_and_permits_drop_to_reenter_routing() {
  let clock = Arc::new(ManualClock::default());
  let mut routing = system_with_clock("RoutingSystem", clock.clone());
  let mut external = system("ExternalSender");
  let pool = routing.actor_of(
    Props::empty().with_router(RouterConfig::new(PoolKind::ScatterGatherFirstCompleted { within: WITHIN }, 1)),
  );
  routing.run_until_idle();
  let entered = Arc::new(AtomicBool::new(false));
  let captured = ReenterOnDrop { router: pool.clone(), dead_letters: routing.dead_letters(), entered: entered.clone() };
  let marker = Arc::new(());
  let weak = Arc::downgrade(&marker);
  let sender = external.function_ref("sender", move |_, _| {
    hint::black_box((&captured, &marker));
  });
  pool.tell("work", sender.clone());
  external.stop(&sender);
  drop(sender);
  drop(external);
  assert!(weak.upgrade().is_some(), "the pending gather owns its recipient");
  *clock.0.lock().unwrap() = WITHIN;
  routing.run_until_idle();
  assert!(entered.load(Ordering::Acquire));
  assert!(weak.upgrade().is_none());
}

#[test]
fn router_uses_supplied_dead_letters_for_cellless_routee_and_sender() {
  use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext};
  use std::sync::mpsc;

  struct CaptureSender(mpsc::Sender<ActorRef>);
  impl Actor for CaptureSender {
    fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      drop(self.0.send(context.sender()));
      Ok(())
    }
  }

  let clock = Arc::new(ManualClock::default());
  let mut routing = system_with_clock("RoutingDeadLetters", clock.clone());
  let dead_letters = routing.dead_letters();

  let mut external = system("ExternalAskee");
  let (tx, rx) = mpsc::channel();
  let askee = external.actor_of(Props::new(move || CaptureSender(tx.clone())));
  external.run_until_idle();

  let pending_routee = askee.ask("make-routee");
  external.run_until_idle();
  let routee_reply_addr = rx.try_recv().expect("routee temporary reply address");

  let pending_sender = askee.ask("make-sender");
  external.run_until_idle();
  let sender_reply_addr = rx.try_recv().expect("sender temporary reply address");

  let logic = Arc::new(ScatterGatherFirstCompletedRoutingLogic::new(WITHIN));
  let router = Router::new(logic, vec![Routee::ActorRef(routee_reply_addr)]);
  router.route(Message::new("question"), sender_reply_addr, &dead_letters);
  routing.run_until_idle();
  external.run_until_idle();

  // The question reached the temporary reply routee using the router's dead
  // letters instead of failing immediately with IllegalStateException.
  assert!(pending_routee.is_completed(), "question must reach the cellless routee");
  assert!(!pending_sender.is_completed(), "sender must wait on the router's clock");

  *clock.0.lock().unwrap() = WITHIN;
  routing.run_until_idle();
  assert!(
    matches!(pending_sender.try_await_result(Duration::ZERO), Err(AskError::Failed(cause)) if cause.is::<AskTimeoutError>()),
    "router's clock must drive the ask timeout"
  );
}

#[test]
fn unqueryable_non_empty_routees_stay_pending_past_within() {
  let clock = Arc::new(ManualClock::default());
  let mut routing = system_with_clock("UnqueryableScatterGather", clock.clone());
  let dead_letters = routing.dead_letters();
  let replies = Arc::new(Mutex::new(Vec::new()));
  let probe = routing.function_ref("probe", {
    let replies = replies.clone();
    move |_, message| replies.lock().unwrap().push(message)
  });
  let worker_hits = Arc::new(AtomicBool::new(false));
  let worker = routing.function_ref("worker", {
    let worker_hits = worker_hits.clone();
    move |_, _| worker_hits.store(true, Ordering::Release)
  });

  let inner_logic = ScatterGatherFirstCompletedRoutingLogic::new(WITHIN);
  let nested_custom = inner_logic.select(&Message::new("inner"), &[Routee::NoRoutee]).into_routee();
  assert!(matches!(nested_custom, Routee::Custom(_)));

  let outer_logic = Arc::new(ScatterGatherFirstCompletedRoutingLogic::new(WITHIN));
  for routee in [nested_custom, Routee::NoRoutee, Routee::Several(DropOneByOne(vec![Routee::ActorRef(worker)]))] {
    let outer_router = Router::new(outer_logic.clone(), vec![routee]);
    outer_router.route(Message::new("outer"), probe.clone(), &dead_letters);
  }
  routing.run_until_idle();
  assert!(replies.lock().unwrap().is_empty(), "non-empty unqueryable routees must not fail immediately");

  *clock.0.lock().unwrap() = WITHIN + Duration::from_secs(1);
  routing.run_until_idle();
  assert!(replies.lock().unwrap().is_empty(), "non-empty unqueryable routees must stay pending past within");
  assert!(!worker_hits.load(Ordering::Acquire), "Several must not be expanded by ScatterGather");
}

#[test]
fn unqueryable_non_empty_routee_send_with_cellless_sender_stays_pending() {
  use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext};
  use std::sync::mpsc;

  struct CaptureSender(mpsc::Sender<ActorRef>);
  impl Actor for CaptureSender {
    fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      drop(self.0.send(context.sender()));
      Ok(())
    }
  }

  let mut external = system("CelllessSenderUnqueryable");
  let (tx, rx) = mpsc::channel();
  let askee = external.actor_of(Props::new(move || CaptureSender(tx.clone())));
  let worker = external.function_ref("worker", |_, _| {});
  external.run_until_idle();

  let logic = ScatterGatherFirstCompletedRoutingLogic::new(WITHIN);
  for routees in [vec![Routee::NoRoutee], vec![Routee::Several(DropOneByOne(vec![Routee::ActorRef(worker)]))]] {
    let pending_sender = askee.ask("make-sender");
    external.run_until_idle();
    let sender_reply_addr = rx.try_recv().expect("sender temporary reply address");
    let selected = logic.select(&Message::new("question"), &routees);
    selected.send(Message::new("question"), sender_reply_addr);
    external.run_until_idle();
    assert!(
      !pending_sender.is_completed(),
      "non-empty unqueryable routee send with a cellless sender must stay pending instead of failing"
    );
  }
}
