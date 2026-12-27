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

//! The temporary reply address of an ask, in the shape of a run against Pekko
//! v2.0.0 (pekko-actor_3 2.0.0): an actor in one system receives a short ask
//! and never answers, and an actor in another system watches the reply
//! address it was asked from.
//!
//! In a system that keeps running, the ask expires at its deadline with an
//! `AskTimeoutException`, and an answer completes it; either way the watcher
//! receives `Terminated` for the reply address, as `PromiseActorRef.stop`
//! does from the future's `onComplete` (`pattern/AskSupport.scala` L654-678,
//! L742-745). ScatterGatherFirstCompleted asks each routee through the same
//! reply address, so its asker is checked the same way.
//!
//! When the system whose scheduler keeps the deadline terminates, the ask
//! never expires and the watcher hears nothing, as the run against Pekko
//! showed (https://github.com/fraktor-io/fraktor-rs/pull/1446#issuecomment-7449493276):
//! the scheduler close drops the timeout, which is not `TaskRunOnClose`
//! (`LightArrayRevolverScheduler.scala` L188-210, `AskSupport.scala`
//! L727-741). An answer that comes later still completes the ask (#1452).
//!
//! These cases are not ported from a single Pekko spec file and are not
//! counted in the ledger.

use core::time::Duration;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::actor::Status;
use fraktor_actor_kernel::kernel::actor::Terminated;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::{AskError, AskFuture};
use fraktor_actor_kernel::kernel::routing::router_config::PoolKind;
use fraktor_actor_kernel::kernel::routing::router_config::RouterConfig;
use fraktor_actor_kernel::kernel::routing::{management::AddRoutee, AskTimeoutException, Routee};
use fraktor_actor_kernel::kernel::timing::timeout::Timeout;
use fraktor_actor_port::Clock;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit::TestProbe;

// The ask expires at this deadline, read on the execution host's wait clock,
// which a test cannot move by hand. However long the setup takes, the ask
// still ends as AskTimedOut and the watcher is still told.
use core::mem;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use std::thread;
const EXPIRING_ASK: Duration = Duration::from_millis(50);
// Long enough that the answer always reaches the ask before its deadline.
const ANSWERED_ASK: Duration = Duration::from_secs(60);
const WAIT: Duration = Duration::from_secs(5);
const NO_MESSAGE_WAIT: Duration = Duration::from_millis(25);

/// Never answers, and tells `probe` the reply address it was asked from.
struct Silent {
  probe: ActorRef,
}

impl Actor for Silent {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.probe.tell(context.sender(), context.self_ref());
    Ok(())
  }
}

struct AskFixture {
  /// When the ask started, before its reply address was captured and watched.
  started: Instant,
  asking: FraktorSpec,
  watching: FraktorSpec,
  pending: AskFuture,
  reply_address: ActorRef,
  watcher: TestProbe,
}

// Asks a silent actor in the asking system, and watches the reply address
// from a probe in the watching system.
fn start_ask(name: &str, base_timeout: Duration) -> AskFixture {
  let mut asking = FraktorSpec::new(&format!("{name}Asking"));
  let mut watching = FraktorSpec::new(&format!("{name}Watching"));
  let timeout = asking.test_kit_settings().dilated(base_timeout);
  let mut captured = TestProbe::new(asking.system_mut());
  let reporter = captured.ref_handle();
  let silent = asking.system_mut().actor_of(Props::new(move || Silent { probe: reporter.clone() }));

  let started = Instant::now();
  let pending = silent.ask_with_timeout("question", Timeout::new(timeout));
  let reply_address = captured.expect_msg_type::<ActorRef>();
  let mut watcher = TestProbe::new(watching.system_mut());
  watcher.watch(&reply_address);
  AskFixture { started, asking, watching, pending, reply_address, watcher }
}

impl AskFixture {
  fn dilated(&self, duration: Duration) -> Duration {
    self.watching.test_kit_settings().dilated(duration)
  }

  fn assert_watcher_told(&mut self) {
    let terminated = self.watcher.expect_msg_terminated_within(Duration::from_secs(1));
    assert_eq!(terminated.target(), &self.reply_address);
    assert!(terminated.existence_confirmed());
    assert!(!terminated.address_terminated());
    let no_message_wait = self.dilated(NO_MESSAGE_WAIT);
    self.watcher.expect_no_message(no_message_wait);
  }

  fn finish(mut self) {
    self.watching.terminate();
    self.asking.terminate();
  }
}

#[test]
fn an_ask_in_a_running_system_expires_at_its_deadline_and_tells_the_watcher() {
  let mut fixture = start_ask("AskExpires", EXPIRING_ASK);

  let outcome = fixture.pending.try_await_result(fixture.dilated(WAIT));
  assert!(matches!(outcome, Err(AskError::AskTimedOut(_))), "expected AskTimedOut, got {outcome:?}");
  fixture.assert_watcher_told();
  fixture.finish();
}

#[test]
fn an_answered_ask_in_a_running_system_completes_and_tells_the_watcher() {
  let mut fixture = start_ask("AskAnswered", ANSWERED_ASK);
  let no_message_wait = fixture.dilated(NO_MESSAGE_WAIT);
  fixture.watcher.expect_no_message(no_message_wait);
  assert!(!fixture.pending.is_completed(), "the ask is pending before the answer");

  fixture.reply_address.tell("answer", fixture.asking.system().dead_letters());
  let answer = fixture.pending.try_await_result(fixture.dilated(WAIT)).expect("the answer completes the ask");
  assert_eq!(answer.downcast_ref::<&str>(), Some(&"answer"));
  fixture.assert_watcher_told();
  fixture.finish();
}

// The deadline of the asks a test terminates the system under. A setup that
// takes half of it is started again, so the ask is still pending when its
// system terminates.
const TERMINATED_ASK: Duration = Duration::from_millis(150);
const PAST_DEADLINE_MARGIN: Duration = Duration::from_millis(100);
const SETUP_ATTEMPTS: usize = 5;

/// Starts setups with `start` until one ends in the first half of the ask's
/// deadline, measured from `started`.
fn set_up_in_time<F>(
  mut start: impl FnMut() -> F,
  started: impl Fn(&F) -> Instant,
  deadline: impl Fn(&F) -> Duration,
  finish: impl Fn(F),
) -> F {
  for _ in 0..SETUP_ATTEMPTS {
    let fixture = start();
    if started(&fixture).elapsed() < deadline(&fixture) / 2 {
      return fixture;
    }
    finish(fixture);
  }
  panic!("no setup ended within half of the ask's deadline in {SETUP_ATTEMPTS} attempts");
}

#[test]
fn an_ask_in_a_terminated_system_stays_pending_past_its_deadline_and_tells_no_watcher() {
  let mut fixture = set_up_in_time(
    || start_ask("AskTerminated", TERMINATED_ASK),
    |fixture| fixture.started,
    |fixture| fixture.dilated(TERMINATED_ASK),
    AskFixture::finish,
  );
  let past_deadline = fixture.dilated(TERMINATED_ASK + PAST_DEADLINE_MARGIN);
  let short_wait = fixture.dilated(Duration::from_millis(30));
  let no_message_wait = fixture.dilated(NO_MESSAGE_WAIT);
  let wait = fixture.dilated(WAIT);

  fixture.asking.terminate();
  thread::sleep(past_deadline);
  let outcome = fixture.pending.try_await_result(short_wait);
  assert!(matches!(outcome, Err(AskError::WaitTimedOut)), "expected the ask to stay pending, got {outcome:?}");
  assert!(!fixture.pending.is_completed(), "the ask stays pending past its deadline");
  fixture.watcher.expect_no_message(no_message_wait);

  fixture.reply_address.tell("answer", fixture.watching.system().dead_letters());
  let answer = fixture.pending.try_await_result(wait).expect("a later answer completes the ask");
  assert_eq!(answer.downcast_ref::<&str>(), Some(&"answer"));
  fixture.assert_watcher_told();
  fixture.watching.terminate();
}

#[test]
fn an_actor_selection_ask_in_a_terminated_system_stays_pending_past_its_deadline() {
  let start = || {
    let mut asking = FraktorSpec::new("SelectionAskTerminatedAsking");
    let timeout = asking.test_kit_settings().dilated(TERMINATED_ASK);
    let mut captured = TestProbe::new(asking.system_mut());
    let reporter = captured.ref_handle();
    let silent = asking.system_mut().actor_of(Props::new(move || Silent { probe: reporter.clone() }));
    let selection = asking.system_mut().actor_selection(&silent.path());
    let started = Instant::now();
    let pending = selection.ask_with_timeout("question", Timeout::new(timeout));
    let reply_address = captured.expect_msg_type::<ActorRef>();
    (started, asking, pending, reply_address)
  };
  let (_, mut asking, pending, reply_address) = set_up_in_time(
    start,
    |(started, ..)| *started,
    |(_, asking, ..)| asking.test_kit_settings().dilated(TERMINATED_ASK),
    |(_, mut asking, ..)| asking.terminate(),
  );
  let past_deadline = asking.test_kit_settings().dilated(TERMINATED_ASK + PAST_DEADLINE_MARGIN);
  let wait = asking.test_kit_settings().dilated(WAIT);
  asking.terminate();
  thread::sleep(past_deadline);
  assert!(!pending.is_completed(), "the selection's ask stays pending past its deadline");

  reply_address.tell("answer", reply_address.clone());
  let answer = pending.try_await_result(wait).expect("a later answer completes the ask");
  assert_eq!(answer.downcast_ref::<&str>(), Some(&"answer"));
}

const WITHIN: Duration = Duration::from_secs(2);

#[derive(Default)]
struct ManualClock(Mutex<Duration>);

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    *self.0.lock().unwrap()
  }
}

type Shared<T> = Arc<Mutex<Vec<T>>>;

// A routee in the watching system that never answers, watches the reply
// address it is asked from, and records the `Terminated` notices it gets.
struct SilentWatchingRoutee {
  reply_addresses: Shared<ActorRef>,
  notices: Shared<Terminated>,
}

impl Actor for SilentWatchingRoutee {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(notice) = message.downcast_ref::<Terminated>() {
      self.notices.lock().unwrap().push(notice.clone());
    } else {
      let reply_address = context.sender();
      context.watch(&reply_address)?;
      self.reply_addresses.lock().unwrap().push(reply_address);
    };
    Ok(())
  }
}

struct ScatterGatherFixture {
  asking: ActorSystem,
  watching: ActorSystem,
  clock: Arc<ManualClock>,
  routee: ActorRef,
  reply_address: ActorRef,
  notices: Shared<Terminated>,
  replies: Shared<Message>,
}

// Asks a scatter-gather pool in the asking system whose only routee lives in
// the watching system. The asker lives in the watching system too, so it
// outlives the asking one, and so does the deadline, which rides on the
// routee's system.
fn start_scatter_gather(name: &str) -> ScatterGatherFixture {
  let mut asking = ActorSystem::new(&format!("{name}Asking"), Arc::new(ChannelBoundary::new()));
  // The deadline of each ask rides on the scheduler of the routee's system,
  // as Pekko's `ref.ask` takes the routee's provider (`AskSupport.scala` L379,
  // L725).
  let clock = Arc::new(ManualClock::default());
  let watching_setup = ActorSystemSetup::empty().with_setup(ClockSetup::new(clock.clone()));
  let mut watching =
    ActorSystem::with_setup(&format!("{name}Watching"), Arc::new(ChannelBoundary::new()), watching_setup);

  let reply_addresses = Shared::<ActorRef>::default();
  let notices = Shared::<Terminated>::default();
  let routee = watching.actor_of({
    let reply_addresses = reply_addresses.clone();
    let notices = notices.clone();
    Props::new(move || SilentWatchingRoutee { reply_addresses: reply_addresses.clone(), notices: notices.clone() })
  });
  let pool = asking.actor_of(
    Props::empty().with_router(RouterConfig::new(PoolKind::ScatterGatherFirstCompleted { within: WITHIN }, 0)),
  );
  let replies = Shared::<Message>::default();
  let asker = watching.function_ref("asker", {
    let replies = replies.clone();
    move |_, message| replies.lock().unwrap().push(message)
  });
  pool.tell(AddRoutee::new(Routee::ActorRef(routee.clone())), asker.clone());
  asking.run_until_idle();
  pool.tell("question", asker);
  asking.run_until_idle();
  watching.run_until_idle();

  let reply_address = reply_addresses.lock().unwrap().pop().expect("the routee received the question");
  assert!(notices.lock().unwrap().is_empty(), "the reply address is alive while the question is pending");
  assert!(replies.lock().unwrap().is_empty(), "the asker has no answer while the question is pending");
  ScatterGatherFixture { asking, watching, clock, routee, reply_address, notices, replies }
}

impl ScatterGatherFixture {
  fn run(&mut self) {
    self.asking.run_until_idle();
    self.watching.run_until_idle();
  }

  fn take_reply(&self) -> Message {
    let replies = mem::take(&mut *self.replies.lock().unwrap());
    assert_eq!(replies.len(), 1, "the asker gets exactly one answer");
    replies.into_iter().next().expect("checked above")
  }

  fn assert_watcher_told(&self) {
    let notices = mem::take(&mut *self.notices.lock().unwrap());
    assert_eq!(notices.len(), 1, "the watcher gets exactly one Terminated for the reply address");
    assert_eq!(notices[0].target(), &self.reply_address);
    assert!(notices[0].existence_confirmed());
    assert!(!notices[0].address_terminated());
  }

  fn finish(self) {
    drop(self.asking.terminate());
    drop(self.watching.terminate());
  }
}

#[test]
fn a_scatter_gather_in_a_running_system_expires_at_within_and_tells_the_watcher() {
  let mut fixture = start_scatter_gather("ScatterGatherExpires");

  *fixture.clock.0.lock().unwrap() = WITHIN - Duration::from_nanos(1);
  fixture.run();
  assert!(fixture.replies.lock().unwrap().is_empty(), "the asker waits until within elapses");

  *fixture.clock.0.lock().unwrap() = WITHIN;
  fixture.run();
  let reply = fixture.take_reply();
  let cause = reply.downcast_ref::<Status>().and_then(Status::cause).expect("the ask fails");
  assert!(cause.downcast_ref::<AskTimeoutException>().is_some(), "the ask fails with AskTimeoutException: {cause}");
  fixture.assert_watcher_told();
  fixture.finish();
}

#[test]
fn an_answered_scatter_gather_in_a_running_system_completes_and_tells_the_watcher() {
  let mut fixture = start_scatter_gather("ScatterGatherAnswered");

  fixture.reply_address.tell("answer", fixture.routee.clone());
  fixture.run();
  let reply = fixture.take_reply();
  assert_eq!(reply.downcast_ref::<&str>(), Some(&"answer"));
  fixture.assert_watcher_told();

  *fixture.clock.0.lock().unwrap() = WITHIN + Duration::from_secs(1);
  fixture.run();
  assert!(fixture.replies.lock().unwrap().is_empty(), "the deadline does not answer again");
  assert!(fixture.notices.lock().unwrap().is_empty(), "the reply address is not reported twice");
  fixture.finish();
}

/// Never answers, and hands the reply address it was asked from to `watcher`.
struct SilentReportingRoutee {
  watcher: ActorRef,
}

impl Actor for SilentReportingRoutee {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.watcher.tell(context.sender(), context.self_ref());
    Ok(())
  }
}

/// Watches each reply address it is handed, and records the `Terminated`
/// notices it gets.
struct ReplyAddressWatcher {
  reply_addresses: Shared<ActorRef>,
  notices: Shared<Terminated>,
}

impl Actor for ReplyAddressWatcher {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(notice) = message.downcast_ref::<Terminated>() {
      self.notices.lock().unwrap().push(notice.clone());
    } else if let Some(reply_address) = message.downcast_ref::<ActorRef>() {
      context.watch(reply_address)?;
      self.reply_addresses.lock().unwrap().push(reply_address.clone());
    };
    Ok(())
  }
}

#[test]
fn a_scatter_gather_whose_routee_system_terminated_stays_pending_past_within_and_tells_no_watcher() {
  // The pool, the asker and the watcher live in the gathering system; the
  // routee, and with it the deadline, live in the routee system.
  let mut gathering = ActorSystem::new("ScatterGatherRouteeTerminatedGathering", Arc::new(ChannelBoundary::new()));
  let clock = Arc::new(ManualClock::default());
  let mut routee_system = ActorSystem::with_setup(
    "ScatterGatherRouteeTerminatedRoutee",
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty().with_setup(ClockSetup::new(clock.clone())),
  );

  let reply_addresses = Shared::<ActorRef>::default();
  let notices = Shared::<Terminated>::default();
  let watcher = gathering.actor_of({
    let reply_addresses = reply_addresses.clone();
    let notices = notices.clone();
    Props::new(move || ReplyAddressWatcher { reply_addresses: reply_addresses.clone(), notices: notices.clone() })
  });
  let routee = routee_system.actor_of(Props::new(move || SilentReportingRoutee { watcher: watcher.clone() }));
  let pool = gathering.actor_of(
    Props::empty().with_router(RouterConfig::new(PoolKind::ScatterGatherFirstCompleted { within: WITHIN }, 0)),
  );
  let replies = Shared::<Message>::default();
  let asker = gathering.function_ref("asker", {
    let replies = replies.clone();
    move |_, message| replies.lock().unwrap().push(message)
  });
  pool.tell(AddRoutee::new(Routee::ActorRef(routee)), asker.clone());
  gathering.run_until_idle();
  pool.tell("question", asker);
  gathering.run_until_idle();
  routee_system.run_until_idle();
  gathering.run_until_idle();
  let reply_address = reply_addresses.lock().unwrap().pop().expect("the watcher got the reply address");

  drop(routee_system.terminate_and_run());
  *clock.0.lock().unwrap() = WITHIN + Duration::from_secs(1);
  drop(routee_system);
  gathering.run_until_idle();
  assert!(replies.lock().unwrap().is_empty(), "the asker has no answer past within");
  assert!(notices.lock().unwrap().is_empty(), "the watcher has no Terminated past within");

  // A watch that reaches the pending address after the termination is kept,
  // not answered at once.
  let late_notices = Shared::<Terminated>::default();
  let late_watcher = gathering.actor_of({
    let notices = late_notices.clone();
    Props::new(move || ReplyAddressWatcher { reply_addresses: Shared::default(), notices: notices.clone() })
  });
  late_watcher.tell(reply_address.clone(), gathering.dead_letters());
  gathering.run_until_idle();
  assert!(late_notices.lock().unwrap().is_empty(), "the pending address is not reported to a new watcher");

  reply_address.tell("answer", gathering.dead_letters());
  gathering.run_until_idle();
  let replies = mem::take(&mut *replies.lock().unwrap());
  assert_eq!(replies.len(), 1, "a later answer reaches the asker once");
  assert_eq!(replies[0].downcast_ref::<&str>(), Some(&"answer"));
  for notices in [&notices, &late_notices] {
    let notices = mem::take(&mut *notices.lock().unwrap());
    assert_eq!(notices.len(), 1, "each watcher gets exactly one Terminated for the reply address");
    assert_eq!(notices[0].target(), &reply_address);
  }
  drop(gathering.terminate());
}
