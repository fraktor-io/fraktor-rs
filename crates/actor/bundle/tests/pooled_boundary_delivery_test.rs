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

//! A system on a pool delivers what is put on its boundary although nobody
//! drives it and no actor runs (#2395).
//!
//! What is sent to `/user`, `/system` and `/`, and what the event stream tells
//! its unsubscriber, travels through the boundary. In Pekko the guardians and
//! the unsubscriber are actors on a dispatcher (`ActorSystem.scala:970-979`,
//! `ActorRefProvider.scala:545-606`, `EventStream.scala:150`), so none of them
//! waits for a caller. A message for a path that names no actor waits for
//! nobody either: the empty reference publishes the `DeadLetter` at the send
//! (`ActorRef.scala:650-684`).
//!
//! No test here drives its system: neither `run_until_idle` and `run_one`,
//! nor a blocking wait of the library (`await_result`), which drives too.

use std::{
  num::NonZeroUsize,
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc::{self, Receiver, Sender},
    Arc, Barrier,
  },
  thread::{self, ThreadId},
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ThreadPoolExecutorFactory;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    dead_letter::{DeadLetter, SuppressedDeadLetter},
    setup::ActorSystemSetup,
    supervision::ActorError,
    system_guardian::{RegisterTerminationHook, TerminationHook, TerminationHookDone},
    Actor, ActorContext, ActorIdentity, Identify, Kill, PoisonPill, Props, UnhandledMessage,
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  event::EventClass,
  message::Message,
};
use fraktor_testkit::test_kit_extension::TestKitSettings;

/// How long a delivery may take, before the time factor.
const WAIT: Duration = Duration::from_secs(10);

/// How many messages the order and the end are tried with.
const MANY: usize = 200;

/// How often the end is asked for while another thread sends.
const ROUNDS: usize = 20;

/// Returns [`WAIT`] scaled by `FRAKTOR_TEST_TIME_FACTOR`, as the original's
/// waits are `dilated` (`TestKitSettings.scala`).
fn dilated_wait(system: &ActorSystem) -> Duration {
  TestKitSettings::from_system(system).dilated(WAIT)
}

/// Waits without driving anything until `done` holds.
fn await_undriven(within: Duration, what: &str, mut done: impl FnMut() -> bool) {
  let deadline = Instant::now() + within;
  while !done() {
    assert!(Instant::now() < deadline, "{what}");
    thread::yield_now();
  }
}

/// A system whose default dispatcher runs on two threads.
fn pooled_system(name: &str) -> ActorSystem {
  let threads = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).unwrap()));
  let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, threads, Throughput::new(5));
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup)
}

/// Reports that it runs and that it has stopped.
struct Reporting {
  events: Sender<&'static str>,
}

impl Reporting {
  fn report(&self, event: &'static str) -> Result<(), ActorError> {
    self.events.send(event).map_err(|error| ActorError::message(error.to_string()))
  }
}

impl Actor for Reporting {
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.report("started")
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.report("received")
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.report("stopped")
  }
}

fn reporting() -> (Props, Receiver<&'static str>) {
  let (events, seen) = mpsc::channel();
  (Props::new(move || Reporting { events: events.clone() }), seen)
}

/// Makes a reference of `listeners` that sends on what `read` finds in each
/// message it is told. It runs where it is told and outlives the end of the
/// system under test.
fn listener<T: Send + 'static>(
  listeners: &mut ActorSystem,
  name: &str,
  read: impl Fn(&Message) -> Option<T> + Send + Sync + 'static,
) -> (ActorRef, Receiver<T>) {
  let (found, seen) = mpsc::channel();
  let reference = listeners.function_ref(name, move |_, message| {
    if let Some(value) = read(&message) {
      // What the drop of a system still finds comes after the test has read.
      found.send(value).ok();
    }
  });
  (reference, seen)
}

/// Reports the number each `UnhandledMessage` and `DeadLetter` of `system`
/// carries.
fn numbered_undelivered(system: &ActorSystem, listeners: &mut ActorSystem, name: &str) -> Receiver<usize> {
  let (reference, seen) = listener(listeners, name, |message| {
    let unhandled = message.downcast_ref::<UnhandledMessage>().map(UnhandledMessage::message);
    let payload = unhandled.or_else(|| message.downcast_ref::<DeadLetter>().map(DeadLetter::message))?;
    payload.downcast_ref::<usize>().copied()
  });
  system.event_stream().subscribe(Some(reference.clone()), EventClass::of::<UnhandledMessage>());
  system.event_stream().subscribe(Some(reference), EventClass::of::<DeadLetter>());
  seen
}

/// `ActorSystem.stop` sends the guardian `StopChild`, which the guardian
/// takes on its dispatcher (`ActorSystem.scala:970-979`).
#[test]
fn stop_reaches_a_top_level_actor_of_an_idle_pool() {
  let mut system = pooled_system("PoolIdleStop");
  let wait = dilated_wait(&system);
  let (props, events) = reporting();
  let actor = system.actor_of(props);
  assert_eq!(events.recv_timeout(wait), Ok("started"));

  system.stop(&actor);

  assert_eq!(events.recv_timeout(wait), Ok("stopped"), "the pool delivers the stop to `/user`");
}

/// The same for a child of `/system` (`ActorRefProvider.scala:592-606`).
#[test]
fn stop_reaches_a_system_actor_of_an_idle_pool() {
  let mut system = pooled_system("PoolIdleSystemStop");
  let wait = dilated_wait(&system);
  let (props, events) = reporting();
  let actor = system.system_actor_of(props, "reporting").expect("the system guardian starts the actor");
  assert_eq!(events.recv_timeout(wait), Ok("started"));

  system.stop(&actor);

  assert_eq!(events.recv_timeout(wait), Ok("stopped"), "the pool delivers the stop to `/system`");
}

/// Every guardian answers `Identify`, as an actor does
/// (`ActorCell.receiveMessage`, `ActorCell.scala:587-601`).
#[test]
fn each_guardian_of_an_idle_pool_answers_identify() {
  let mut listeners = pooled_system("PoolIdleIdentifyListeners");
  let system = pooled_system("PoolIdleIdentify");
  let wait = dilated_wait(&system);
  let (asker, answers) = listener(&mut listeners, "asker", |message| {
    message.downcast_ref::<ActorIdentity>().map(|identity| identity.actor_ref().map(|found| found.path().to_string()))
  });

  for guardian in [system.guardian(), system.system_guardian()] {
    guardian.tell(Identify::new("who"), asker.clone());
    assert_eq!(answers.recv_timeout(wait), Ok(Some(guardian.path().to_string())));
  }
  system.actor_selection_from_string("/").tell(Identify::new("root"), asker);
  assert_eq!(answers.recv_timeout(wait), Ok(Some(String::from("fraktor://PoolIdleIdentify/"))));
}

/// A message a guardian does not handle is published as unhandled, also when
/// a selection names the guardian (`Actor.scala:658-662`).
#[test]
fn a_guardian_of_an_idle_pool_takes_an_ordinary_message() {
  let mut listeners = pooled_system("PoolIdleUnhandledListeners");
  let system = pooled_system("PoolIdleUnhandled");
  let wait = dilated_wait(&system);
  let (reference, unhandled) = listener(&mut listeners, "unhandled", |message| {
    message.downcast_ref::<UnhandledMessage>().and_then(|found| found.message().downcast_ref::<&'static str>().copied())
  });
  system.event_stream().subscribe(Some(reference), EventClass::of::<UnhandledMessage>());

  system.guardian().tell("direct", system.dead_letters());
  assert_eq!(unhandled.recv_timeout(wait), Ok("direct"));
  system.actor_selection_from_string("/system").tell("selected", system.dead_letters());
  assert_eq!(unhandled.recv_timeout(wait), Ok("selected"));
}

/// `PoisonPill` and `Kill` stop `/user`, and the system ends with it
/// (`ActorRefProvider.scala:320-334`).
#[test]
fn stopping_the_user_guardian_of_an_idle_pool_ends_the_system() {
  for (name, kill) in [("PoolIdlePoison", false), ("PoolIdleKill", true)] {
    let system = pooled_system(name);
    let wait = dilated_wait(&system);
    let end = system.when_terminated();
    if kill {
      system.guardian().tell(Kill, system.dead_letters());
    } else {
      system.guardian().tell(PoisonPill, system.dead_letters());
    }
    await_undriven(wait, "the system ends once `/user` has stopped", || end.is_completed());
  }
}

/// What a guardian does not handle stays in the order one sender sent it.
#[test]
fn an_idle_pool_keeps_the_order_of_what_one_sender_tells_a_guardian() {
  let mut listeners = pooled_system("PoolIdleOrderListeners");
  let system = pooled_system("PoolIdleOrder");
  let undelivered = numbered_undelivered(&system, &mut listeners, "undelivered");
  let guardian = system.system_guardian();

  for number in 0..MANY {
    guardian.tell(number, system.dead_letters());
  }

  let wait = dilated_wait(&system);
  let numbers: Vec<usize> =
    (0..MANY).map(|_| undelivered.recv_timeout(wait).expect("the pool delivers to `/system`")).collect();
  assert_eq!(numbers, (0..MANY).collect::<Vec<_>>());
  assert!(undelivered.try_recv().is_err(), "each message is delivered once");
}

/// Reports the thread each `DeadLetter` of `system` is published on and what
/// it carries.
fn dead_letter_threads(system: &ActorSystem, listeners: &mut ActorSystem) -> Receiver<(ThreadId, &'static str)> {
  let (reference, seen) = listener(listeners, "dead-letter-threads", |message| {
    let letter = message.downcast_ref::<DeadLetter>()?;
    Some((thread::current().id(), *letter.message().downcast_ref::<&'static str>()?))
  });
  system.event_stream().subscribe(Some(reference), EventClass::of::<DeadLetter>());
  seen
}

/// Tells `system` messages that reach nobody and asserts that each is a
/// `DeadLetter` by the time the send returns, published on this thread. No
/// other thread publishes meanwhile, which could take the `DeadLetter` over.
fn assert_dead_letters_at_the_send(system: &ActorSystem, listeners: &mut ActorSystem) {
  let letters = dead_letter_threads(system, listeners);
  let here = thread::current().id();
  let path = system.guardian().path().with_child("nobody");

  system.actor_selection(&path).tell("selected", system.dead_letters());
  assert_eq!(letters.try_recv(), Ok((here, "selected")), "a selection that matches nothing");
  system.resolve_actor_ref(&path).tell("resolved", system.dead_letters());
  assert_eq!(letters.try_recv(), Ok((here, "resolved")), "a reference that resolved to no actor");
  assert!(letters.try_recv().is_err(), "each message is one dead letter");
}

/// An empty reference publishes the `DeadLetter` inside `!`
/// (`EmptyLocalActorRef.!`, `ActorRef.scala:650-684`), and a selection that
/// matches nothing tells such a reference (`ActorSelection.scala:225-254`).
#[test]
fn an_idle_pool_makes_the_dead_letter_of_a_missing_path_at_the_send() {
  let mut listeners = pooled_system("PoolIdleMissingListeners");
  let system = pooled_system("PoolIdleMissing");
  assert_dead_letters_at_the_send(&system, &mut listeners);
}

/// The same on a system its caller drives, before the caller does.
#[test]
fn a_system_driven_by_hand_makes_the_dead_letter_of_a_missing_path_at_the_send() {
  let mut listeners = pooled_system("HandMissingListeners");
  let system = ActorSystem::new("HandMissing", Arc::new(ChannelBoundary::new()));
  assert_dead_letters_at_the_send(&system, &mut listeners);
}

/// The recipient a `DeadLetter` of a selection names is an empty reference
/// too, so what it is told is another `DeadLetter` at the send.
#[test]
fn the_recipient_of_a_selections_dead_letter_makes_a_dead_letter_at_the_send() {
  let mut listeners = pooled_system("PoolIdleEmptyListeners");
  let system = pooled_system("PoolIdleEmpty");
  let (reference, recipients) = listener(&mut listeners, "recipients", |message| {
    message.downcast_ref::<DeadLetter>().map(|letter| letter.recipient().clone())
  });
  system.event_stream().subscribe(Some(reference), EventClass::of::<DeadLetter>());
  system.actor_selection_from_string("/user/nobody").tell("first", system.dead_letters());
  let empty = recipients.try_recv().expect("the selection makes a dead letter at the send");

  empty.tell("second", system.dead_letters());

  let again = recipients.try_recv().expect("the empty reference makes a dead letter at the send");
  assert_eq!(again.path(), empty.path());
}

/// An empty reference names itself in the `SuppressedDeadLetter`, and does not
/// publish a `DeadLetter` again, but takes what it carries when that is
/// suppressed or an `Identify` (`EmptyLocalActorRef.!` and `specialHandle`,
/// `ActorRef.scala:656-692`).
#[test]
fn a_reference_that_resolved_to_no_actor_handles_the_special_messages_itself() {
  let mut listeners = pooled_system("PoolIdleSpecialListeners");
  let system = pooled_system("PoolIdleSpecial");
  let nobody = system.resolve_actor_ref(&system.guardian().path().with_child("nobody"));
  let no_sender = system.dead_letters();
  let (reference, events) = listener(&mut listeners, "events", |message| {
    let suppressed =
      message.downcast_ref::<SuppressedDeadLetter>().map(|found| ("suppressed", found.recipient().path()));
    suppressed.or_else(|| message.downcast_ref::<DeadLetter>().map(|found| ("dead", found.recipient().path())))
  });
  let (asker, answers) = listener(&mut listeners, "asker", |message| {
    message.downcast_ref::<ActorIdentity>().map(|found| found.actor_ref().is_none())
  });
  system.event_stream().subscribe(Some(reference.clone()), EventClass::of::<DeadLetter>());
  system.event_stream().subscribe(Some(reference), EventClass::of::<SuppressedDeadLetter>());

  nobody.tell(PoisonPill, no_sender.clone());
  assert_eq!(events.try_recv(), Ok(("suppressed", nobody.path())));
  nobody.tell(DeadLetter::new(PoisonPill, asker.clone(), no_sender.clone()), no_sender.clone());
  assert_eq!(events.try_recv(), Ok(("suppressed", nobody.path())), "a dead letter that carries a suppressed message");
  nobody.tell(DeadLetter::new(Identify::new("who"), asker.clone(), no_sender.clone()), no_sender.clone());
  assert_eq!(answers.try_recv(), Ok(true), "a dead letter that carries an `Identify` is answered");
  nobody.tell(DeadLetter::new("plain", asker, no_sender.clone()), no_sender.clone());
  assert!(events.try_recv().is_err(), "a dead letter is not published again");
  nobody.tell(SuppressedDeadLetter::new(PoisonPill, no_sender.clone(), no_sender.clone()), no_sender);
  assert_eq!(events.try_recv(), Ok(("dead", nobody.path())), "a suppressed dead letter is no suppressed message");
}

/// Holds its thread in the first message until the test lets it go.
struct Held {
  events: Sender<&'static str>,
  release: Arc<Barrier>,
}

impl Actor for Held {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.events.send("received").map_err(|error| ActorError::message(error.to_string()))?;
    self.release.wait();
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.events.send("stopped").map_err(|error| ActorError::message(error.to_string()))
  }
}

/// The guardian answers `StopChild` with `Terminate` to the child, and a
/// mailbox handles a system message before the next ordinary one
/// (`Mailbox.scala:262-295`). A message that waits at the child meanwhile is
/// a `DeadLetter` (`Mailbox.scala:354-368`).
#[test]
fn a_stop_overtakes_the_messages_that_wait_at_the_actor() {
  let mut listeners = pooled_system("PoolStopOvertakesListeners");
  let mut system = pooled_system("PoolStopOvertakes");
  let wait = dilated_wait(&system);
  let dead_letters = numbered_undelivered(&system, &mut listeners, "dead-letters");
  let (asker, answers) = listener(&mut listeners, "asker", |message| message.is::<ActorIdentity>().then_some(()));
  let (events, seen) = mpsc::channel();
  let release = Arc::new(Barrier::new(2));
  let held = Arc::clone(&release);
  let actor = system.actor_of(Props::new(move || Held { events: events.clone(), release: Arc::clone(&held) }));
  actor.tell(0_usize, system.dead_letters());
  assert_eq!(seen.recv_timeout(wait), Ok("received"));
  actor.tell(1_usize, system.dead_letters());

  system.stop(&actor);
  // `/user` takes its messages in order, so its answer comes after the stop.
  system.guardian().tell(Identify::new("stop taken"), asker);
  assert_eq!(answers.recv_timeout(wait), Ok(()));
  release.wait();

  assert_eq!(seen.recv_timeout(wait), Ok("stopped"), "the stop comes before the message that waits");
  assert_eq!(dead_letters.recv_timeout(wait), Ok(1), "the message that waited is a dead letter");
  assert!(dead_letters.try_recv().is_err());
}

/// An event only the subscriber of the test takes.
#[derive(Debug)]
struct Tick;

/// The unsubscriber watches a subscriber from its subscription on and takes
/// it off the stream once it has stopped (`EventStream.scala:150`,
/// `EventStreamUnsubscriber.scala:39-64`). An event then reaches nobody and
/// makes no dead letter.
#[test]
fn a_stopped_subscriber_leaves_the_event_stream_of_an_idle_pool() {
  let mut listeners = pooled_system("PoolIdleSubscriberListeners");
  let mut system = pooled_system("PoolIdleSubscriber");
  let wait = dilated_wait(&system);
  let (reference, dead_ticks) = listener(&mut listeners, "dead-ticks", |message| {
    message.downcast_ref::<DeadLetter>().filter(|letter| letter.message().is::<Tick>()).map(|_| ())
  });
  system.event_stream().subscribe(Some(reference), EventClass::of::<DeadLetter>());
  let (props, events) = reporting();
  let subscriber = system.actor_of(props);
  assert_eq!(events.recv_timeout(wait), Ok("started"));
  system.event_stream().subscribe(Some(subscriber.clone()), EventClass::of::<Tick>());
  system.event_stream().publish(Tick);
  assert_eq!(events.recv_timeout(wait), Ok("received"));

  subscriber.tell(PoisonPill, system.dead_letters());
  assert_eq!(events.recv_timeout(wait), Ok("stopped"));

  // A closed mailbox makes the dead letter on the publisher's thread, so an
  // event without one after `publish` returns reached nobody.
  await_undriven(wait, "the unsubscriber takes the stopped subscriber off the stream", || {
    system.event_stream().publish(Tick);
    dead_ticks.try_iter().count() == 0
  });
}

/// Registers with `/system` as a termination hook, and reports once the
/// guardian has taken the registration.
struct Hook {
  system_guardian: ActorRef,
  events: Sender<&'static str>,
}

impl Hook {
  /// A test that has failed no longer listens. Failing then would restart the
  /// hook, whose start asks for the next answer to fail on, without an end.
  fn report(&self, event: &'static str) {
    self.events.send(event).ok();
  }
}

impl Actor for Hook {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.tell(&self.system_guardian, RegisterTerminationHook);
    context.tell(&self.system_guardian, Identify::new("registered"));
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<ActorIdentity>() {
      self.report("registered");
    } else if message.is::<TerminationHook>() {
      self.report("hooked");
      context.tell(&self.system_guardian, TerminationHookDone);
    }
    Ok(())
  }
}

/// `/system` takes a hook's registration while nobody drives the system, and
/// asks the hook to run before it stops (`ActorRefProvider.scala:345-375`).
#[test]
fn a_termination_hook_registers_with_an_idle_pool() {
  let mut system = pooled_system("PoolIdleHook");
  let wait = dilated_wait(&system);
  let (events, seen) = mpsc::channel();
  let system_guardian = system.system_guardian();
  let props = Props::new(move || Hook { system_guardian: system_guardian.clone(), events: events.clone() });
  system.system_actor_of(props, "hook").expect("the system guardian starts the hook");
  assert_eq!(seen.recv_timeout(wait), Ok("registered"), "the pool delivers the registration");

  let end = system.terminate();

  assert_eq!(seen.recv_timeout(wait), Ok("hooked"), "`/system` asks the hook to run");
  await_undriven(wait, "the pool completes the end", || end.is_completed());
}

/// Sends messages through what `to` makes of a system while the system ends,
/// and asserts that each is taken once.
fn assert_each_is_taken_once_at_the_end(name: &str, to: impl Fn(&ActorSystem) -> Box<dyn Fn(usize) + Send>) {
  let mut listeners = pooled_system(&format!("{name}Listeners"));
  for round in 0..ROUNDS {
    let system = pooled_system(&format!("{name}{round}"));
    let wait = dilated_wait(&system);
    let taken = numbered_undelivered(&system, &mut listeners, &format!("taken-{round}"));
    let send = to(&system);
    let sent = Arc::new(AtomicUsize::new(0));
    let progress = Arc::clone(&sent);
    let sender = thread::spawn(move || {
      for number in 0..MANY {
        send(number);
        progress.store(number + 1, Ordering::SeqCst);
      }
    });
    await_undriven(wait, "the sender sends", || sent.load(Ordering::SeqCst) >= round * MANY / ROUNDS);
    let end = system.terminate();
    sender.join().expect("the sender ends");

    let mut seen: Vec<usize> = (0..MANY)
      .map(|count| taken.recv_timeout(wait).unwrap_or_else(|_| panic!("round {round}: {count} of {MANY} messages")))
      .collect();
    seen.sort_unstable();
    assert_eq!(seen, (0..MANY).collect::<Vec<_>>(), "round {round}: each message is taken once");
    await_undriven(wait, "the pool completes the end", || end.is_completed());
    assert!(taken.try_recv().is_err(), "round {round}: nothing follows the end");
  }
}

/// While the system ends, a message for `/system` is still either delivered
/// or one `DeadLetter`: none is lost and none is taken twice. A mailbox that
/// closes sends what it holds to dead letters (`Mailbox.scala:355-373`).
#[test]
fn a_message_that_meets_the_end_is_delivered_or_one_dead_letter() {
  assert_each_is_taken_once_at_the_end("PoolEnd", |system| {
    let (guardian, no_sender) = (system.system_guardian(), system.dead_letters());
    Box::new(move |number| guardian.tell(number, no_sender.clone()))
  });
}

/// The same for a selection that names no actor: each message is one
/// `DeadLetter`, whether the system runs, ends or has ended
/// (`ActorRef.scala:650-684`).
#[test]
fn a_message_for_a_missing_path_that_meets_the_end_is_one_dead_letter() {
  assert_each_is_taken_once_at_the_end("PoolEndMissing", |system| {
    let nobody = system.actor_selection_from_string("/user/nobody");
    let no_sender = system.dead_letters();
    Box::new(move |number| nobody.tell(number, no_sender.clone()))
  });
}
