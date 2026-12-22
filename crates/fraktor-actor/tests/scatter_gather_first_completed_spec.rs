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
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::deploy::GroupKind;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::actor::Status;
use fraktor_actor_kernel::kernel::actor::Terminated;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::AskError;
use fraktor_actor_kernel::kernel::routing::router_config::GroupRouterConfig;
use fraktor_actor_kernel::kernel::routing::router_config::PoolKind;
use fraktor_actor_kernel::kernel::routing::router_config::RouterConfig;
use fraktor_actor_kernel::kernel::routing::{management::AddRoutee, AskTimeoutException, Broadcast, Routee};
use fraktor_actor_port::Clock;

use core::error;
use core::fmt;
use core::mem;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const WITHIN: Duration = Duration::from_secs(5);

#[derive(Default)]
struct ManualClock(Mutex<Duration>);

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    *self.0.lock().unwrap()
  }
}

struct World {
  system: ActorSystem,
  clock: Arc<ManualClock>,
  probe: ActorRef,
  replies: Arc<Mutex<Vec<(ActorRef, Message)>>>,
  letters: Arc<Mutex<Vec<DeadLetter>>>,
}

impl World {
  fn new() -> Self {
    let mut system = ActorSystem::new("ScatterGatherSpec", Arc::new(ChannelBoundary::new()));
    let clock = Arc::new(ManualClock::default());
    system.set_clock(clock.clone());
    let replies: Arc<Mutex<Vec<_>>> = Arc::default();
    let probe = system.function_ref("probe", {
      let replies = replies.clone();
      move |sender, message| {
        replies.lock().unwrap().push((sender.cloned().expect("a gathered reply carries its sender"), message))
      }
    });
    let letters: Arc<Mutex<Vec<_>>> = Arc::default();
    let collector = system.function_ref("dead-letter-collector", {
      let letters = letters.clone();
      move |_, message| letters.lock().unwrap().push(message.downcast_ref::<DeadLetter>().unwrap().clone())
    });
    assert!(system.event_stream().subscribe(Some(collector), EventClass::of::<DeadLetter>()));
    Self { system, clock, probe, replies, letters }
  }

  // The guardian starts an attached router in its turn, so each helper runs
  // the system once without moving the clock before the test sends to it.
  fn pool(&mut self, props: Props, size: usize, within: Duration) -> ActorRef {
    let pool = self
      .system
      .actor_of(props.with_router(RouterConfig::new(PoolKind::ScatterGatherFirstCompleted { within }, size)));
    self.system.run_until_idle();
    pool
  }

  fn group(&mut self, workers: &[ActorRef], within: Duration) -> ActorRef {
    let group = self.system.actor_of(Props::empty().with_group_router(GroupRouterConfig::new(
      GroupKind::ScatterGatherFirstCompleted { within },
      workers.iter().map(|actor| actor.path().to_string()).collect(),
    )));
    self.system.run_until_idle();
    group
  }

  fn advance_to(&mut self, elapsed: Duration) {
    *self.clock.0.lock().unwrap() = elapsed;
    self.system.run_until_idle();
  }

  fn replace_clock(&mut self, now: Duration) {
    self.clock = Arc::new(ManualClock(Mutex::new(now)));
    self.system.set_clock(self.clock.clone());
  }

  fn take_replies(&self) -> Vec<(ActorRef, Message)> {
    mem::take(&mut *self.replies.lock().unwrap())
  }

  fn record_routee(&mut self, log: &Requests, name: &str) -> ActorRef {
    self.system.actor_of_named(recording_props(log), name).expect("routee spawns")
  }
}

type Requests = Arc<Mutex<Vec<(ActorRef, ActorRef, Message)>>>;

#[derive(Clone)]
struct RecordRequest(Requests);

impl Actor for RecordRequest {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.0.lock().unwrap().push((context.self_ref(), context.sender(), message));
    Ok(())
  }
}

fn recording_props(requests: &Requests) -> Props {
  let requests = requests.clone();
  Props::new(move || RecordRequest(requests.clone()))
}

struct BroadcastCounter {
  total: i32,
  done: Arc<Mutex<Vec<(i32, ActorRef)>>>,
}

impl Actor for BroadcastCounter {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(value) = message.downcast_ref::<i32>() {
      self.total += value;
    } else if message.downcast_ref::<&str>() == Some(&"end") {
      self.done.lock().unwrap().push((self.total, context.sender()));
    };
    Ok(())
  }
}

// Scatter-gather group: deliver a broadcast message using the !
#[test]
fn group_broadcast_tell_reaches_each_routee_with_the_original_sender() {
  let mut world = World::new();
  let done = Arc::new(Mutex::new(Vec::new()));
  let workers = ["one", "two"].map(|name| {
    let done = done.clone();
    world.system.actor_of_named(Props::new(move || BroadcastCounter { total: 0, done: done.clone() }), name).unwrap()
  });
  let group = world.group(&workers, Duration::from_secs(1));
  group.tell(Broadcast::new(1_i32), world.probe.clone());
  group.tell(Broadcast::new("end"), world.probe.clone());
  world.system.run_until_idle();
  assert_eq!(*done.lock().unwrap(), [(1, world.probe.clone()), (1, world.probe.clone())]);
}

struct Stop(Option<i32>);

struct NumberedActor {
  id: i32,
  stopped: Arc<Mutex<Vec<i32>>>,
}

impl Actor for NumberedActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(stop) = message.downcast_ref::<Stop>() {
      if stop.0.is_none_or(|id| id == self.id) {
        context.stop(&context.self_ref());
      }
    } else if message.downcast_ref::<i32>() != Some(&self.id) {
      context.tell(&context.sender(), self.id);
    };
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.stopped.lock().unwrap().push(self.id);
    Ok(())
  }
}

// Scatter-gather group: return response, even if one of the actors has stopped
#[test]
fn group_broadcast_ask_gets_the_surviving_routees_response() {
  let mut world = World::new();
  let stopped = Arc::new(Mutex::new(Vec::new()));
  let workers = [(1, "actor-one"), (14, "actor-fourteen")].map(|(id, name)| {
    let stopped = stopped.clone();
    world.system.actor_of_named(Props::new(move || NumberedActor { id, stopped: stopped.clone() }), name).unwrap()
  });
  let group = world.group(&workers, Duration::from_secs(3));
  group.tell(Broadcast::new(Stop(Some(1))), world.probe.clone());
  world.system.run_until_idle();
  let stopped_ids = stopped.lock().unwrap().clone();
  assert_eq!(stopped_ids, [1]);

  let ask = group.ask(Broadcast::new(0_i32));
  world.system.run_until_idle();
  let reply = ask.try_await_result(Duration::ZERO).expect("the surviving routee replies");
  assert_eq!(reply.downcast_ref::<i32>(), Some(&14));
}

// Scatter-gather pool: without routees should reply immediately
#[test]
fn empty_pool_replies_immediately_without_dead_lettering_the_request() {
  let mut world = World::new();
  let pool = world.pool(Props::empty(), 0, WITHIN);
  pool.tell("hello", world.probe.clone());
  let replies = world.take_replies();
  assert_eq!(replies.len(), 1, "empty scatter-gather must reply without advancing its clock");
  let cause = replies[0].1.downcast_ref::<Status>().and_then(Status::cause).expect("timeout failure");
  assert_eq!(cause.to_string(), "Timeout due to no routees");
  assert!(world.letters.lock().unwrap().is_empty());
}

#[test]
fn pool_scatter_gathers_once_and_dead_letters_only_duplicate_replies() {
  let mut world = World::new();
  let requests = Requests::default();
  let pool = world.pool(recording_props(&requests), 2, WITHIN);
  pool.tell("work", world.probe.clone());
  world.system.run_until_idle();
  let requests = requests.lock().unwrap();
  assert_eq!(requests.len(), 2, "scatter-gather asks each routee");
  let (first, first_reply, first_message) = &requests[0];
  let (second, second_reply, second_message) = &requests[1];
  assert_ne!(first, second);
  assert_ne!(first_reply, second_reply);
  assert_eq!(first_message.downcast_ref::<&str>(), Some(&"work"));
  assert_eq!(second_message.downcast_ref::<&str>(), Some(&"work"));

  second_reply.tell(Status::success("winner"), second.clone());
  first_reply.tell("loser", first.clone());
  let replies = world.take_replies();
  assert_eq!(replies.len(), 1);
  assert_eq!(replies[0].0, world.system.dead_letters());
  assert_eq!(replies[0].1.downcast_ref::<&str>(), Some(&"winner"));
  assert!(world.letters.lock().unwrap().is_empty(), "a loser's first reply completes its own ask");

  second_reply.tell("duplicate", second.clone());
  world.advance_to(WITHIN);
  let letters = world.letters.lock().unwrap();
  assert_eq!(letters.len(), 1);
  assert_eq!(letters[0].recipient(), second_reply);
  assert_eq!(letters[0].message().downcast_ref::<&str>(), Some(&"duplicate"));
  assert!(world.take_replies().is_empty(), "completed asks cannot time out");
}

#[derive(Debug)]
struct Rejected;

impl fmt::Display for Rejected {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("routee rejected")
  }
}

impl error::Error for Rejected {}

#[test]
fn group_scatter_gather_keeps_a_failing_first_reply_and_tries_the_live_selection() {
  let mut world = World::new();
  let requests = Requests::default();
  let stopped = world.system.actor_of_named(Props::empty(), "stopped").unwrap();
  let one = world.record_routee(&requests, "one");
  let two = world.record_routee(&requests, "two");
  let group = world.group(&[stopped.clone(), one, two], WITHIN);
  world.system.stop(&stopped);
  world.system.run_until_idle();

  let ask = group.ask("work");
  world.system.run_until_idle();
  assert!(!ask.is_completed(), "a stopped selection is different from a stopped actor ref");
  let requests = requests.lock().unwrap();
  let [(first, first_reply, _), (second, second_reply, _)] = requests.as_slice() else {
    panic!("expected both live selections to be asked, got {}", requests.len());
  };
  first_reply.tell(Status::failure(Rejected), first.clone());
  second_reply.tell("success", second.clone());
  match ask.try_await_result(Duration::ZERO) {
    | Err(AskError::Failed(cause)) => assert!(cause.is::<Rejected>()),
    | other => panic!("expected the first result to fail, got {other:?}"),
  }
}

#[test]
fn pool_expires_at_within_and_dead_letters_late_replies() {
  let mut world = World::new();
  let requests = Requests::default();
  let pool = world.pool(recording_props(&requests), 2, WITHIN);
  pool.tell("work", world.probe.clone());
  world.system.run_until_idle();
  world.advance_to(WITHIN - Duration::from_nanos(1));
  assert!(world.take_replies().is_empty());

  world.advance_to(WITHIN);
  let replies = world.take_replies();
  assert_eq!(replies.len(), 1, "nonempty scatter-gather replies once when within elapses");
  let cause = replies[0].1.downcast_ref::<Status>().and_then(Status::cause).expect("ask timeout failure");
  assert!(cause.to_string().starts_with("Ask timed out on ["));
  let requests = requests.lock().unwrap();
  assert_eq!(requests.len(), 2);
  for (routee, replier, _) in requests.iter() {
    replier.tell("late", routee.clone());
  }
  let letters = world.letters.lock().unwrap();
  assert_eq!(letters.len(), 2);
  for (letter, (routee, replier, _)) in letters.iter().zip(requests.iter()) {
    assert_eq!(letter.sender(), routee);
    assert_eq!(letter.recipient(), replier);
    assert_eq!(letter.message().downcast_ref::<&str>(), Some(&"late"));
  }
  assert!(world.take_replies().is_empty());
}

#[test]
fn moving_the_clock_forward_or_backward_preserves_the_remaining_gather_timeout() {
  for installed in [Duration::from_secs(100), Duration::from_secs(1)] {
    let mut world = World::new();
    world.advance_to(Duration::from_secs(10));
    let pool = world.pool(Props::empty(), 1, WITHIN);
    pool.tell("work", world.probe.clone());
    world.advance_to(Duration::from_secs(12));
    world.replace_clock(installed);

    let deadline = installed + Duration::from_secs(3);
    world.advance_to(deadline - Duration::from_nanos(1));
    assert!(world.take_replies().is_empty(), "gather expired early after moving to {installed:?}");
    world.advance_to(deadline);
    let replies = world.take_replies();
    assert_eq!(replies.len(), 1, "gather must expire at the rebased deadline");
    let cause = replies[0].1.downcast_ref::<Status>().and_then(Status::cause).expect("ask timeout");
    assert!(cause.is::<AskTimeoutException>());
    world.advance_to(deadline + WITHIN);
    assert!(world.take_replies().is_empty());
  }
}

enum ReplyWatch {
  Watch(ActorRef),
  Unwatch(ActorRef),
}

struct WatchingRoutee {
  requests: Requests,
  notices: Arc<Mutex<Vec<Terminated>>>,
}

impl Actor for WatchingRoutee {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(notice) = message.downcast_ref::<Terminated>() {
      self.notices.lock().unwrap().push(notice.clone());
    } else if let Some(command) = message.downcast_ref::<ReplyWatch>() {
      match command {
        | ReplyWatch::Watch(target) => context.watch(target),
        | ReplyWatch::Unwatch(target) => context.unwatch(target),
      };
    } else {
      let replier = context.sender();
      context.watch(&replier);
      self.requests.lock().unwrap().push((context.self_ref(), replier, message));
    };
    Ok(())
  }
}

fn start_watched_gather(world: &mut World, notices: &Arc<Mutex<Vec<Terminated>>>) -> (ActorRef, ActorRef) {
  let requests = Requests::default();
  let props = {
    let requests = requests.clone();
    let notices = notices.clone();
    Props::new(move || WatchingRoutee { requests: requests.clone(), notices: notices.clone() })
  };
  let pool = world.pool(props, 1, WITHIN);
  pool.tell("work", world.probe.clone());
  world.system.run_until_idle();
  let (routee, replier, _) = requests.lock().unwrap().pop().expect("routee received the question");
  (routee, replier)
}

fn assert_terminated_once(notices: &Mutex<Vec<Terminated>>, replier: &ActorRef) {
  let notices = mem::take(&mut *notices.lock().unwrap());
  assert_eq!(notices.len(), 1);
  assert_eq!(notices[0].target(), replier);
  assert!(notices[0].existence_confirmed());
  assert!(!notices[0].address_terminated());
}

#[test]
fn watching_a_gather_replier_notifies_once_after_reply_or_timeout() {
  for replies_before_timeout in [true, false] {
    let mut world = World::new();
    let notices = Arc::new(Mutex::new(Vec::new()));
    let (routee, replier) = start_watched_gather(&mut world, &notices);
    assert!(notices.lock().unwrap().is_empty(), "the temporary sender is alive while waiting");
    let installed = Duration::from_secs(100);
    world.replace_clock(installed);
    let deadline = installed + WITHIN;

    if replies_before_timeout {
      replier.tell("done", routee.clone());
      world.system.run_until_idle();
    } else {
      world.advance_to(deadline);
    }
    assert_eq!(world.take_replies().len(), 1);
    assert_terminated_once(&notices, &replier);

    replier.tell("late", routee.clone());
    world.advance_to(deadline + Duration::from_secs(1));
    assert!(notices.lock().unwrap().is_empty());
    assert!(world.take_replies().is_empty());

    routee.tell(ReplyWatch::Watch(replier.clone()), world.probe.clone());
    world.system.run_until_idle();
    assert_terminated_once(&notices, &replier);
  }
}

fn assert_watch_survives_a_panicking_sender(reply_before_timeout: bool) {
  let mut world = World::new();
  let replies = world.replies.clone();
  world.probe = world.system.function_ref("panicking-sender", move |sender, message| {
    replies.lock().unwrap().push((sender.cloned().expect("a gathered reply carries its sender"), message));
    panic!("gather sender failed");
  });
  let notices = Arc::new(Mutex::new(Vec::new()));
  let (routee, replier) = start_watched_gather(&mut world, &notices);
  let panicking_watcher = world.system.function_ref("panicking-watcher", |_, _| panic!("gather watcher failed"));
  world.system.watch(&panicking_watcher, &replier);
  assert!(notices.lock().unwrap().is_empty());

  let failure = catch_unwind(AssertUnwindSafe(|| {
    if reply_before_timeout {
      replier.tell("done", routee.clone());
    } else {
      world.advance_to(WITHIN);
    }
  }))
  .expect_err("the sender callback panics");
  assert_eq!(failure.downcast_ref::<&str>(), Some(&"gather sender failed"));
  world.system.run_until_idle();
  let replies = world.take_replies();
  assert_eq!(replies.len(), 1);
  if reply_before_timeout {
    assert_eq!(replies[0].1.downcast_ref::<&str>(), Some(&"done"));
  } else {
    let cause = replies[0].1.downcast_ref::<Status>().and_then(Status::cause).expect("timeout failure");
    assert!(cause.is::<AskTimeoutException>());
  }
  assert_terminated_once(&notices, &replier);

  replier.tell("duplicate", routee);
  world.advance_to(WITHIN + Duration::from_secs(1));
  assert!(notices.lock().unwrap().is_empty());
  assert!(world.take_replies().is_empty());
}

#[test]
fn scatter_gather_reply_notifies_watchers_when_the_sender_panics() {
  assert_watch_survives_a_panicking_sender(true);
}

#[test]
fn scatter_gather_timeout_notifies_watchers_when_the_sender_panics() {
  assert_watch_survives_a_panicking_sender(false);
}

#[test]
fn unwatching_a_gather_replier_suppresses_its_termination_notice() {
  let mut world = World::new();
  let notices = Arc::new(Mutex::new(Vec::new()));
  let (routee, replier) = start_watched_gather(&mut world, &notices);
  routee.tell(ReplyWatch::Unwatch(replier), world.probe.clone());
  world.system.run_until_idle();
  world.advance_to(WITHIN);
  assert_eq!(world.take_replies().len(), 1);
  assert!(notices.lock().unwrap().is_empty());
}

#[test]
fn classic_ask_reports_empty_and_expired_gathers_as_failures() {
  let mut world = World::new();
  let empty = world.pool(Props::empty(), 0, WITHIN).ask("empty");
  let busy = world.pool(Props::empty(), 1, WITHIN).ask("busy");
  match empty.try_await_result(Duration::ZERO) {
    | Err(AskError::Failed(cause)) => assert_eq!(cause.to_string(), "Timeout due to no routees"),
    | other => panic!("empty pool must fail the ask immediately, got {other:?}"),
  }
  world.advance_to(WITHIN);
  match busy.try_await_result(Duration::ZERO) {
    | Err(AskError::Failed(cause)) => assert!(cause.to_string().starts_with("Ask timed out on [")),
    | other => panic!("the gather must fail the ask when within elapses, got {other:?}"),
  }
}

#[test]
fn zero_within_rejects_live_routees_without_delivering_the_question() {
  let mut world = World::new();
  let requests = Requests::default();
  let pool = world.pool(recording_props(&requests), 1, Duration::ZERO);
  let routee = world.record_routee(&requests, "selected");
  let group = world.group(&[routee], Duration::ZERO);
  for router in [pool, group] {
    let ask = router.ask("work");
    match ask.try_await_result(Duration::ZERO) {
      | Err(AskError::Failed(cause)) => assert!(cause.to_string().starts_with("Timeout length must be positive")),
      | other => panic!("a zero duration must fail before sending the question, got {other:?}"),
    }
  }
  world.system.run_until_idle();
  assert!(requests.lock().unwrap().is_empty());
  assert!(world.letters.lock().unwrap().is_empty());
}

#[test]
fn a_stopped_actor_ref_fails_the_gather_immediately_and_the_live_routee_is_still_asked() {
  let mut world = World::new();
  let requests = Requests::default();
  let pool = world.pool(recording_props(&requests), 1, WITHIN);
  let stopped = world.system.actor_of_named(Props::empty(), "stopped").unwrap();
  world.system.stop(&stopped);
  world.system.run_until_idle();
  assert!(world.system.is_actor_terminated(&stopped));
  // Stop notification to the router head will be processed on the next run.
  pool.tell(AddRoutee::new(Routee::ActorRef(stopped.clone())), world.probe.clone());
  assert!(world.system.run_one());

  let ask = pool.ask("work");
  match ask.try_await_result(Duration::ZERO) {
    | Err(AskError::Failed(cause)) => assert!(cause.to_string().contains("had already been terminated")),
    | other => panic!("asking a stopped ref must fail immediately, got {other:?}"),
  }
  world.system.run_until_idle();
  assert_eq!(requests.lock().unwrap().len(), 1);
  let letters = world.letters.lock().unwrap();
  assert_eq!(letters.len(), 1);
  assert_eq!(letters[0].recipient(), &stopped);
  assert_eq!(letters[0].message().downcast_ref::<&str>(), Some(&"work"));
}
