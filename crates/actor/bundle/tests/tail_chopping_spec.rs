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

//! Pekko v2.0.0: `actor-tests/src/test/scala/org/apache/pekko/routing/TailChoppingSpec.scala`.
//!
//! The four cases of the original come first, each under its name. Their actors
//! sleep in `receive` as the original's do, so they run on threads of a pool, and
//! every time of a case is multiplied by the time factor of the tests. The other
//! tests drive the router by a manual clock (#1254).

use core::time::Duration;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ForkJoinExecutorFactory;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::deploy::GroupKind;
use fraktor_actor_kernel::kernel::actor::scheduler::ScheduleError;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::actor::Status;
use fraktor_actor_kernel::kernel::dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::router_config::GroupRouterConfig;
use fraktor_actor_kernel::kernel::routing::router_config::PoolKind;
use fraktor_actor_kernel::kernel::routing::router_config::RouterConfig;
use fraktor_actor_kernel::kernel::routing::tail_chopping::TailChoppingRoutingLogic;
use fraktor_actor_kernel::kernel::routing::{AskTimeoutError, Broadcast, Routee, Router};
use fraktor_actor_port::Clock;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit::{TestLatch, TestProbe};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;

/// The original's `newActor`.
struct SleepingActor {
  times: usize,
  sleep_time: Duration,
}

impl Actor for SleepingActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message == "stop" {
      context.stop(&context.self_ref());
    } else if message == "times" {
      context.tell(&context.sender(), self.times);
    } else {
      self.times += 1;
      thread::sleep(dilated(self.sleep_time));
      context.tell(&context.sender(), "ack");
    }
    Ok(())
  }
}

fn dilated(duration: Duration) -> Duration {
  TestTimeFactor::from_env().dilated(duration)
}

fn spec() -> FraktorSpec {
  let threads = ForkJoinExecutorFactory::new(NonZeroUsize::MIN.saturating_add(3));
  let dispatchers =
    Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, Arc::new(threads), Throughput::new(5));
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  FraktorSpec::with_setup("TailChoppingSpec", setup)
}

fn new_actor(spec: &mut FraktorSpec, id: usize, sleep_time: Duration) -> ActorRef {
  let props = Props::new(move || SleepingActor { times: 0, sleep_time });
  spec.system_mut().actor_of_named(props, &format!("Actor:{id}")).expect("the name is free")
}

fn tail_chopping_group(
  spec: &mut FraktorSpec,
  routees: &[&ActorRef],
  within: Duration,
  interval: Duration,
) -> ActorRef {
  let paths = routees.iter().map(|routee| routee.path().to_string()).collect();
  let kind = GroupKind::TailChopping { within: dilated(within), interval: dilated(interval) };
  spec.system_mut().actor_of(Props::empty().with_group_router(GroupRouterConfig::new(kind, paths)))
}

/// `Await.result(ref ? "times", timeout.duration)` of each of `actors`.
fn times(probe: &mut TestProbe, actors: &[&ActorRef]) -> Vec<usize> {
  let mut times = |actor: &&ActorRef| {
    probe.send(actor, "times");
    probe.expect_msg_type::<usize>()
  };
  actors.iter().map(&mut times).collect()
}

struct Counter {
  sum: Arc<AtomicUsize>,
  done_latch: TestLatch,
}

impl Actor for Counter {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message == "end" {
      self.done_latch.count_down();
    } else if let Some(added) = message.downcast_ref::<usize>() {
      self.sum.fetch_add(*added, Ordering::SeqCst);
    }
    Ok(())
  }
}

// Tail-chopping group must: "deliver a broadcast message using the !"
#[test]
fn deliver_a_broadcast_message_using_the_tell() {
  let mut spec = spec();
  let done_latch = TestLatch::new(2, spec.test_kit_settings());
  let [counter1, counter2] = [(); 2].map(|()| Arc::new(AtomicUsize::new(0)));
  let mut new_counter = |counter: &Arc<AtomicUsize>| {
    let (sum, latch) = (Arc::clone(counter), done_latch.clone());
    spec.system_mut().actor_of(Props::new(move || Counter { sum: Arc::clone(&sum), done_latch: latch.clone() }))
  };
  let (actor1, actor2) = (new_counter(&counter1), new_counter(&counter2));
  let routed_actor =
    tail_chopping_group(&mut spec, &[&actor1, &actor2], Duration::from_secs(1), Duration::from_millis(100));
  routed_actor.tell(Broadcast::new(1_usize), routed_actor.no_sender());
  routed_actor.tell(Broadcast::new("end"), routed_actor.no_sender());

  done_latch.ready(spec.system(), TestLatch::DEFAULT_TIMEOUT);

  assert_eq!(counter1.load(Ordering::SeqCst), 1);
  assert_eq!(counter2.load(Ordering::SeqCst), 1);
  spec.terminate();
}

// Tail-chopping group must: "return response from second actor after inactivity from first one"
#[test]
fn return_response_from_second_actor_after_inactivity_from_first_one() {
  let mut spec = spec();
  let actor1 = new_actor(&mut spec, 1, Duration::from_millis(1));
  let actor2 = new_actor(&mut spec, 2, Duration::from_millis(1));
  let mut probe = TestProbe::new(spec.system_mut());
  let routed_actor =
    tail_chopping_group(&mut spec, &[&actor1, &actor2], Duration::from_secs(1), Duration::from_millis(50));

  probe.send(&routed_actor, "");
  probe.expect_msg("ack");

  // `oneOfShouldEqual(1, 1, actor1, actor2)`: one actor answered, and it was asked once.
  let times = times(&mut probe, &[&actor1, &actor2]);
  assert_eq!(times.iter().filter(|times| **times == 1).count(), 1, "{times:?}");

  routed_actor.tell(Broadcast::new("stop"), routed_actor.no_sender());
  spec.terminate();
}

// Tail-chopping group must: "throw exception if no result will arrive within given time"
#[test]
fn throw_exception_if_no_result_will_arrive_within_given_time() {
  let mut spec = spec();
  let actor1 = new_actor(&mut spec, 3, Duration::from_millis(500));
  let actor2 = new_actor(&mut spec, 4, Duration::from_millis(500));
  let mut probe = TestProbe::new(spec.system_mut());
  let routed_actor =
    tail_chopping_group(&mut spec, &[&actor1, &actor2], Duration::from_millis(300), Duration::from_millis(50));

  probe.send(&routed_actor, "");
  let failure = probe.expect_msg_type::<Status>();
  assert!(failure.cause().is_some_and(|cause| cause.is::<AskTimeoutError>()), "{failure:?}");

  assert_eq!(times(&mut probe, &[&actor1, &actor2]), [1, 1]);

  routed_actor.tell(Broadcast::new("stop"), routed_actor.no_sender());
  spec.terminate();
}

// Tail-chopping group must: "reply ASAP"
#[test]
fn reply_asap() {
  let mut spec = spec();
  let actor1 = new_actor(&mut spec, 5, Duration::from_secs(1));
  let actor2 = new_actor(&mut spec, 6, Duration::from_secs(4));
  let mut probe = TestProbe::new(spec.system_mut());
  let routed_actor =
    tail_chopping_group(&mut spec, &[&actor1, &actor2], Duration::from_secs(5), Duration::from_millis(100));

  probe.send(&routed_actor, "");
  probe.expect_msg_within(Duration::from_secs(2), "ack");

  routed_actor.tell(Broadcast::new("stop"), routed_actor.no_sender());
  spec.terminate();
}

#[derive(Default)]
struct ManualClock(Mutex<Duration>);

impl ManualClock {
  fn advance(&self, delta: Duration) {
    let mut now = self.0.lock().unwrap();
    *now = now.saturating_add(delta);
  }
}

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    *self.0.lock().unwrap()
  }
}

struct CountingResponder {
  hits: Arc<AtomicUsize>,
  reply_on_receive: bool,
  reply_text: &'static str,
}

impl Actor for CountingResponder {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.hits.fetch_add(1, Ordering::SeqCst);
    if self.reply_on_receive {
      let sender = context.sender();
      context.tell(&sender, self.reply_text);
    }
    Ok(())
  }
}

fn new_world(name: &str) -> (ActorSystem, Arc<ManualClock>, ActorRef, Arc<Mutex<Vec<Message>>>) {
  let clock = Arc::new(ManualClock::default());
  let mut system = ActorSystem::with_setup(
    name,
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty().with_setup(ClockSetup::new(clock.clone())),
  );
  let replies: Arc<Mutex<Vec<Message>>> = Arc::default();
  let probe = system.function_ref("probe", {
    let replies = replies.clone();
    move |_, message| replies.lock().unwrap().push(message)
  });
  (system, clock, probe, replies)
}

#[test]
fn tail_chopping_group_returns_response_from_second_actor_after_interval() {
  let (mut system, clock, probe, replies) = new_world("TailChoppingSecondActorSpec");
  let silent_hits = Arc::new(AtomicUsize::new(0));
  let active_hits = Arc::new(AtomicUsize::new(0));
  let silent = system.actor_of(Props::new({
    let hits = silent_hits;
    move || CountingResponder { hits: hits.clone(), reply_on_receive: false, reply_text: "never" }
  }));
  let active = system.actor_of(Props::new({
    let hits = active_hits.clone();
    move || CountingResponder { hits: hits.clone(), reply_on_receive: true, reply_text: "ack" }
  }));
  let group = system.actor_of(Props::empty().with_group_router(GroupRouterConfig::new(
    GroupKind::TailChopping { within: Duration::from_secs(1), interval: Duration::from_millis(50) },
    vec![silent.path().to_string(), active.path().to_string()],
  )));
  system.run_until_idle();

  group.tell("work", probe);
  system.run_until_idle();
  if replies.lock().unwrap().is_empty() {
    // First randomly chosen routee was silent; advancing by `interval` asks the second.
    clock.advance(Duration::from_millis(50));
    system.run_until_idle();
  }

  let received = replies.lock().unwrap().drain(..).collect::<Vec<_>>();
  assert_eq!(received.len(), 1);
  assert_eq!(received[0].downcast_ref::<&str>(), Some(&"ack"));
  assert_eq!(active_hits.load(Ordering::SeqCst), 1);

  // Advancing past `within` must not emit a duplicate timeout failure.
  clock.advance(Duration::from_secs(2));
  system.run_until_idle();
  assert!(replies.lock().unwrap().is_empty());
}

#[test]
fn tail_chopping_group_fails_with_ask_timeout_when_no_routee_replies_within_deadline() {
  let (mut system, clock, probe, replies) = new_world("TailChoppingTimeoutSpec");
  let h1 = Arc::new(AtomicUsize::new(0));
  let h2 = Arc::new(AtomicUsize::new(0));
  let a1 = system.actor_of(Props::new({
    let h1 = h1.clone();
    move || CountingResponder { hits: h1.clone(), reply_on_receive: false, reply_text: "never" }
  }));
  let a2 = system.actor_of(Props::new({
    let h2 = h2.clone();
    move || CountingResponder { hits: h2.clone(), reply_on_receive: false, reply_text: "never" }
  }));
  let group = system.actor_of(Props::empty().with_group_router(GroupRouterConfig::new(
    GroupKind::TailChopping { within: Duration::from_millis(300), interval: Duration::from_millis(50) },
    vec![a1.path().to_string(), a2.path().to_string()],
  )));
  system.run_until_idle();

  group.tell("work", probe);
  system.run_until_idle();
  assert_eq!(h1.load(Ordering::SeqCst) + h2.load(Ordering::SeqCst), 1);

  clock.advance(Duration::from_millis(50));
  system.run_until_idle();
  assert_eq!(h1.load(Ordering::SeqCst), 1);
  assert_eq!(h2.load(Ordering::SeqCst), 1);
  assert!(replies.lock().unwrap().is_empty());

  clock.advance(Duration::from_millis(250));
  system.run_until_idle();
  let received = replies.lock().unwrap().drain(..).collect::<Vec<_>>();
  assert_eq!(received.len(), 1);
  let status = received[0].downcast_ref::<Status>().expect("Status::Failure");
  assert!(status.cause().is_some_and(|cause| cause.is::<AskTimeoutError>()));
}

#[test]
fn tail_chopping_pool_delivers_and_replies_immediately_when_first_routee_responds() {
  let (mut system, clock, probe, replies) = new_world("TailChoppingPoolSpec");
  let hits = Arc::new(AtomicUsize::new(0));
  let pool = system.actor_of(
    Props::new({
      let hits = hits.clone();
      move || CountingResponder { hits: hits.clone(), reply_on_receive: true, reply_text: "fast-ack" }
    })
    .with_router(RouterConfig::new(
      PoolKind::TailChopping { within: Duration::from_secs(5), interval: Duration::from_millis(100) },
      3,
    )),
  );
  system.run_until_idle();

  pool.tell("req", probe);
  system.run_until_idle();

  let received = replies.lock().unwrap().drain(..).collect::<Vec<_>>();
  assert_eq!(received.len(), 1);
  assert_eq!(received[0].downcast_ref::<&str>(), Some(&"fast-ack"));
  assert_eq!(hits.load(Ordering::SeqCst), 1);

  // Interval timer was cancelled on completion, so no backup requests are sent.
  clock.advance(Duration::from_secs(10));
  system.run_until_idle();
  assert_eq!(hits.load(Ordering::SeqCst), 1);
  assert!(replies.lock().unwrap().is_empty());
}

// Every delivery asks each routee once, an interval apart, in an order of its
// own (`TailChopping.scala:544-575`).
#[test]
fn tail_chopping_group_asks_every_routee_once_in_an_order_of_the_delivery() {
  const ROUTEES: usize = 5;
  let interval = Duration::from_millis(50);
  let (mut system, clock, probe, _replies) = new_world("TailChoppingOrderSpec");
  let hits: Vec<Arc<AtomicUsize>> = (0..ROUTEES).map(|_| Arc::default()).collect();
  let paths = hits
    .iter()
    .map(|hits| {
      let hits = hits.clone();
      let silent = move || CountingResponder { hits: hits.clone(), reply_on_receive: false, reply_text: "never" };
      system.actor_of(Props::new(silent)).path().to_string()
    })
    .collect();
  let kind = GroupKind::TailChopping { within: Duration::from_secs(1), interval };
  let group = system.actor_of(Props::empty().with_group_router(GroupRouterConfig::new(kind, paths)));
  system.run_until_idle();

  let mut orders = Vec::new();
  for delivery in 1..=10 {
    group.tell("work", probe.clone());
    system.run_until_idle();
    let mut order: Vec<usize> = Vec::new();
    for asked in 1..=ROUTEES {
      let new = (0..ROUTEES).filter(|&at| hits[at].load(Ordering::SeqCst) == delivery && !order.contains(&at));
      let new: Vec<usize> = new.collect();
      order.extend(new);
      assert_eq!(order.len(), asked, "one more routee after each interval");
      clock.advance(interval);
      system.run_until_idle();
    }
    clock.advance(Duration::from_secs(1));
    system.run_until_idle();
    assert!(hits.iter().all(|hits| hits.load(Ordering::SeqCst) == delivery), "nobody is asked twice");
    orders.push(order);
  }
  assert!(orders.iter().any(|order| order != &orders[0]), "the deliveries shuffle on their own");
}

#[test]
fn tail_chopping_rejects_zero_interval_without_asking_routees() {
  let (mut system, _clock, probe, replies) = new_world("TailChoppingZeroIntervalSpec");
  let hits = Arc::new(AtomicUsize::new(0));
  let pool = system.actor_of(
    Props::new({
      let hits = hits.clone();
      move || CountingResponder { hits: hits.clone(), reply_on_receive: true, reply_text: "ack" }
    })
    .with_router(RouterConfig::new(
      PoolKind::TailChopping { within: Duration::from_secs(1), interval: Duration::ZERO },
      3,
    )),
  );
  system.run_until_idle();

  pool.tell("req", probe);
  system.run_until_idle();

  assert_eq!(hits.load(Ordering::SeqCst), 0);
  let received = replies.lock().unwrap().drain(..).collect::<Vec<_>>();
  assert_eq!(received.len(), 1);
  let status = received[0].downcast_ref::<Status>().expect("Status::Failure");
  assert!(status.cause().is_some_and(|cause| cause.is::<ScheduleError>()));
}

/// Keeps the address that each question came from, and answers nothing by itself.
struct Silent(Arc<Mutex<Vec<ActorRef>>>);

impl Actor for Silent {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.0.lock().unwrap().push(context.sender());
    Ok(())
  }
}

/// Makes `count` silent routees, and returns them with the addresses that they are asked from.
fn silent_routees(system: &mut ActorSystem, count: usize) -> (Vec<ActorRef>, Arc<Mutex<Vec<ActorRef>>>) {
  let asked = Arc::<Mutex<Vec<ActorRef>>>::default();
  let routees = (0..count)
    .map(|_| {
      let asked = Arc::clone(&asked);
      system.actor_of(Props::new(move || Silent(Arc::clone(&asked))))
    })
    .collect();
  system.run_until_idle();
  (routees, asked)
}

fn dead_letters_of(system: &mut ActorSystem) -> Arc<Mutex<Vec<DeadLetter>>> {
  let letters = Arc::<Mutex<Vec<DeadLetter>>>::default();
  let heard = Arc::clone(&letters);
  let listener = system.function_ref("letters", move |_, message| {
    heard.lock().unwrap().extend(message.downcast_ref::<DeadLetter>().cloned());
  });
  assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>()));
  letters
}

/// Sends a question to `routees` with a `within` of 300 ms and an interval of 100 ms.
fn chop(system: &mut ActorSystem, routees: &[ActorRef], asker: &ActorRef) {
  let logic = TailChoppingRoutingLogic::new(Duration::from_millis(300), Duration::from_millis(100));
  let routees = routees.iter().cloned().map(Routee::ActorRef).collect();
  Router::new(Arc::new(logic), routees).route(Message::new("question"), asker.clone(), &system.dead_letters());
  system.run_until_idle();
}

fn ask_failure(reply: &Message) -> String {
  let cause = reply.downcast_ref::<Status>().and_then(Status::cause).expect("a failure");
  cause.downcast_ref::<AskTimeoutError>().expect("a failure of the ask").message().to_owned()
}

// `promise.completeWith(ref.ask(message))` (`TailChopping.scala:95-96`) fails at once for a routee that
// `isTerminated` (`AskSupport.scala:371-374`), and the routee gets the question without a sender.
#[test]
fn a_terminated_routee_fails_the_delivery_at_once() {
  let (mut system, clock, probe, replies) = new_world("TailChoppingTerminatedSpec");
  let (routees, asked) = silent_routees(&mut system, 2);
  let letters = dead_letters_of(&mut system);
  system.stop(&routees[0]);
  system.stop(&routees[1]);
  system.run_until_idle();

  chop(&mut system, &routees, &probe);

  let failure = ask_failure(replies.lock().unwrap().first().expect("the sender is answered without a deadline"));
  let of = |routee: &ActorRef| format!("Recipient [{routee}] had already been terminated. Message of type [&str].");
  assert!(routees.iter().any(|routee| failure == of(routee)), "{failure}");
  assert_eq!(letters.lock().unwrap().len(), 1, "the question is a dead letter");
  assert!(routees.contains(letters.lock().unwrap()[0].recipient()));

  clock.advance(Duration::from_secs(1));
  system.run_until_idle();
  assert_eq!(replies.lock().unwrap().len(), 1, "nobody else is asked, and no deadline follows");
  assert!(asked.lock().unwrap().is_empty());
  assert_eq!(letters.lock().unwrap().len(), 1);
}

// `PromiseActorRef` ends `within` after its own question (`AskSupport.scala:724-746`). What comes later is a
// dead letter that names the address (`AskSupport.scala:615-619`).
#[test]
fn a_reply_after_the_deadline_of_its_round_is_a_dead_letter() {
  let (mut system, clock, probe, replies) = new_world("TailChoppingLateReplySpec");
  let (routees, asked) = silent_routees(&mut system, 1);
  let letters = dead_letters_of(&mut system);
  chop(&mut system, &routees, &probe);
  let address = asked.lock().unwrap()[0].clone();

  clock.advance(Duration::from_millis(299));
  system.run_until_idle();
  assert!(!address.is_terminated(), "the address waits until its deadline");
  clock.advance(Duration::from_millis(1));
  system.run_until_idle();
  assert!(address.is_terminated(), "the deadline stops the address");
  // Both deadlines are due in one tick. That of the delivery goes to the dispatcher of the router
  // (`LightArrayRevolverScheduler.scala:403-407`), and that of the ask ends on the scheduler itself
  // (`AskSupport.scala:727`), so the asker hears of the routee.
  let failure = ask_failure(&replies.lock().unwrap()[0]);
  assert!(
    failure.starts_with(&format!("Ask timed out on [{}] after [300 ms]. Message of type [", routees[0])),
    "{failure}"
  );

  address.tell("late", routees[0].clone());
  system.run_until_idle();

  let letters = letters.lock().unwrap();
  assert_eq!(letters.len(), 1, "the late reply is a dead letter");
  assert_eq!(letters[0].message().downcast_ref::<&str>(), Some(&"late"));
  assert_eq!(letters[0].recipient(), &address);
  assert_eq!(letters[0].sender(), &routees[0]);
  assert_eq!(replies.lock().unwrap().len(), 1);
}

// The `onComplete` of the promise cancels the rounds and the deadline of the delivery alone
// (`TailChopping.scala:106-111`), so the second address still takes a reply for an interval.
#[test]
fn the_address_of_a_later_round_outlives_the_delivery() {
  let (mut system, clock, probe, replies) = new_world("TailChoppingLaterRoundSpec");
  let (routees, asked) = silent_routees(&mut system, 2);
  let letters = dead_letters_of(&mut system);
  chop(&mut system, &routees, &probe);
  for _ in 0..3 {
    clock.advance(Duration::from_millis(100));
    system.run_until_idle();
  }
  assert_eq!(replies.lock().unwrap().len(), 1, "the delivery has timed out");
  let second = asked.lock().unwrap()[1].clone();
  assert!(!second.is_terminated(), "the second round has its own deadline");

  second.tell("late", second.no_sender());
  assert!(letters.lock().unwrap().is_empty(), "the ask of the second round takes the reply");
  assert!(second.is_terminated());
  second.tell("later", second.no_sender());
  system.run_until_idle();

  assert_eq!(letters.lock().unwrap().len(), 1, "an address takes one reply");
  assert_eq!(replies.lock().unwrap().len(), 1);
}
