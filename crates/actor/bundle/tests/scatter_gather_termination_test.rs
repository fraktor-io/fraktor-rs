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

// Terminating the system of a scatter-gather pool while a routee in another
// system has not answered: the deadline of the routee's ask rides on the
// routee's system, so it still fails the ask at `within` and tells the
// watchers of the reply address.
//
// Verified against Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f):
// `ScatterGatherFirstCompletedRoutees.send` asks each routee with `ref.ask`
// (`routing/ScatterGatherFirstCompleted.scala` L67-69), whose `PromiseActorRef`
// takes the scheduler of the routee's provider (`pattern/AskSupport.scala`
// L379, L725). At the deadline the promise fails with `AskTimeoutException`,
// and `stop` sends each watcher `DeathWatchNotification(this,
// existenceConfirmed = true, addressTerminated = false)` (L654-678), which the
// watcher receives as `Terminated`; a `Watch` that reaches a stopped one is
// answered the same way (L635-641). The pool pipes the result to the asker
// on the parasitic execution context, whatever the pool's system.
// These cases are not ported from a single Pekko spec file and are not counted
// in the ledger.

use core::time::Duration;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};

use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::actor::Status;
use fraktor_actor_kernel::kernel::actor::Terminated;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::router_config::PoolKind;
use fraktor_actor_kernel::kernel::routing::router_config::RouterConfig;
use fraktor_actor_kernel::kernel::routing::{management::AddRoutee, AskTimeoutException, Routee};
use fraktor_actor_port::Clock;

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

type Repliers = Arc<Mutex<Vec<ActorRef>>>;
type Notices = Arc<Mutex<Vec<Terminated>>>;
type Replies = Arc<Mutex<Vec<Message>>>;

enum WatchAgain {
  Watch(ActorRef),
}

// A routee in another system that watches the temporary reply address it is
// asked from, and records the `Terminated` notices it gets.
struct WatchingRoutee {
  repliers: Repliers,
  notices: Notices,
}

impl Actor for WatchingRoutee {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(notice) = message.downcast_ref::<Terminated>() {
      self.notices.lock().unwrap().push(notice.clone());
    } else if let Some(WatchAgain::Watch(target)) = message.downcast_ref::<WatchAgain>() {
      context.watch(target)?;
    } else {
      let replier = context.sender();
      context.watch(&replier)?;
      self.repliers.lock().unwrap().push(replier);
    };
    Ok(())
  }
}

struct Fixture {
  gather_system: ActorSystem,
  routee_system: ActorSystem,
  clock: Arc<ManualClock>,
  routee: ActorRef,
  replier: ActorRef,
  notices: Notices,
  replies: Replies,
}

// Starts a scatter-gather pool in one system whose only routee lives in
// another system and watches the reply address of the question it receives.
// The asker lives in the other system too, so it outlives the gathering one.
// The deadline rides on the routee's system, whose clock the test moves.
fn start() -> Fixture {
  let mut gather_system = ActorSystem::new("ScatterGatherTerminationGather", Arc::new(ChannelBoundary::new()));
  let clock = Arc::new(ManualClock::default());
  let mut routee_system = ActorSystem::with_setup(
    "ScatterGatherTerminationRoutee",
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty().with_setup(ClockSetup::new(clock.clone())),
  );

  let repliers = Repliers::default();
  let notices = Notices::default();
  let routee = routee_system.actor_of({
    let repliers = repliers.clone();
    let notices = notices.clone();
    Props::new(move || WatchingRoutee { repliers: repliers.clone(), notices: notices.clone() })
  });

  let pool = gather_system.actor_of(
    Props::empty().with_router(RouterConfig::new(PoolKind::ScatterGatherFirstCompleted { within: WITHIN }, 0)),
  );
  let replies = Replies::default();
  let asker = routee_system.function_ref("asker", {
    let replies = replies.clone();
    move |_, message| replies.lock().unwrap().push(message)
  });
  pool.tell(AddRoutee::new(Routee::ActorRef(routee.clone())), asker.clone());
  gather_system.run_until_idle();
  pool.tell("work", asker);
  gather_system.run_until_idle();
  routee_system.run_until_idle();

  let replier = repliers.lock().unwrap().pop().expect("the routee in the other system received the question");
  assert!(notices.lock().unwrap().is_empty(), "the reply address is alive while the question is pending");
  assert!(replies.lock().unwrap().is_empty(), "the asker has no answer while the question is pending");
  Fixture { gather_system, routee_system, clock, routee, replier, notices, replies }
}

fn assert_terminated_once(notices: &Notices, replier: &ActorRef) {
  let notices = mem::take(&mut *notices.lock().unwrap());
  assert_eq!(notices.len(), 1, "the watcher gets exactly one Terminated for the reply address");
  assert_eq!(notices[0].target(), replier);
  assert!(notices[0].existence_confirmed());
  assert!(!notices[0].address_terminated());
}

fn assert_timed_out_once(replies: &Replies) {
  let replies = mem::take(&mut *replies.lock().unwrap());
  assert_eq!(replies.len(), 1, "the asker gets exactly one answer");
  let cause = replies[0].downcast_ref::<Status>().and_then(Status::cause).expect("the ask fails");
  assert!(cause.downcast_ref::<AskTimeoutException>().is_some(), "the ask fails with AskTimeoutException: {cause}");
}

impl Fixture {
  fn assert_pending(&self) {
    assert!(self.replies.lock().unwrap().is_empty(), "the asker has no answer");
    assert!(self.notices.lock().unwrap().is_empty(), "the watcher has no Terminated");
  }

  fn move_clock_to(&mut self, now: Duration) {
    *self.clock.0.lock().unwrap() = now;
    self.routee_system.run_until_idle();
  }
}

#[test]
fn terminating_only_the_gathering_system_leaves_the_ask_to_its_deadline() {
  let mut fixture = start();

  drop(fixture.gather_system.terminate_and_run());
  fixture.routee_system.run_until_idle();
  fixture.assert_pending();

  fixture.move_clock_to(WITHIN - Duration::from_nanos(1));
  fixture.assert_pending();

  fixture.move_clock_to(WITHIN);
  assert_timed_out_once(&fixture.replies);
  assert_terminated_once(&fixture.notices, &fixture.replier);

  fixture.move_clock_to(WITHIN + Duration::from_secs(1));
  fixture.assert_pending();
  drop(fixture.routee_system.terminate_and_run());
}

#[test]
fn an_answer_after_the_gathering_system_terminated_completes_the_ask() {
  let mut fixture = start();
  drop(fixture.gather_system.terminate_and_run());
  fixture.routee_system.run_until_idle();

  fixture.replier.tell("answer", fixture.routee.clone());
  fixture.routee_system.run_until_idle();

  let replies = mem::take(&mut *fixture.replies.lock().unwrap());
  assert_eq!(replies.len(), 1, "the asker gets exactly one answer");
  assert_eq!(replies[0].downcast_ref::<&str>(), Some(&"answer"));
  assert_terminated_once(&fixture.notices, &fixture.replier);

  fixture.move_clock_to(WITHIN + Duration::from_secs(1));
  fixture.assert_pending();
  drop(fixture.routee_system.terminate_and_run());
}

#[test]
fn the_ended_reply_address_does_not_notify_again_and_answers_a_new_watch_at_once() {
  let mut fixture = start();
  drop(fixture.gather_system.terminate_and_run());
  fixture.move_clock_to(WITHIN);
  assert_timed_out_once(&fixture.replies);
  assert_terminated_once(&fixture.notices, &fixture.replier);

  fixture.move_clock_to(WITHIN + Duration::from_secs(1));
  fixture.assert_pending();

  // A watch that reaches the ended reply address is answered at once, as
  // Pekko answers a `Watch` that reaches a stopped `PromiseActorRef`.
  fixture.routee.tell(WatchAgain::Watch(fixture.replier.clone()), fixture.routee_system.dead_letters());
  fixture.routee_system.run_until_idle();
  assert_terminated_once(&fixture.notices, &fixture.replier);
  drop(fixture.routee_system.terminate_and_run());
}
