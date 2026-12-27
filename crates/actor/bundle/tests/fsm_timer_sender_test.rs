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

// Regression cases for the delivery of FSM timer messages (#369).
//
// These are not ported from a Pekko test file and are not counted in the
// ledger. The inputs and expectations are those of
// docs/design/issue-369-fsm-timer-sender.md, sections 2, 4, and 6, which read
// Pekko v2.0.0:
//
// - A named timer is scheduled without a sender (`FSM.scala:141-151`), so its
//   state function sees the dead letters as `sender()`, and the machine alone
//   receives the message: it is not passed on to the actor whose event started
//   the timer, nor to anyone else.
// - An accepted named mark hands its message to the current state function once
//   (`FSM.scala:822-833,858-871`).
// - A mark of an old generation is dropped (`FSM.scala:822-823`).
// - A message that the cell of an actor handles itself carries no mark, so a
//   cancel cannot drop it once it is queued (`FSM.scala:141-145`).
// - The state timer is scheduled by the machine itself (`FSM.scala:901-904`,
//   whose implicit sender is `self`, `Actor.scala:518`), so its mark has the
//   machine as its sender.
// - A stopped mailbox hands each queued envelope to the dead letters with the
//   sender it carries (`Mailbox.scala:422-426,1052-1055`), which is the
//   corrected premise of #377.
//
// The requester (the actor whose event starts a timer), the reporter (the
// actor a state function tells explicitly), and the machine are three
// different actors. Every case runs on a manual clock.

use core::time::Duration;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};

use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::supervision::SupervisorStrategy;
use fraktor_actor_kernel::kernel::actor::{
  dead_letter::DeadLetter,
  fsm::{Fsm, FsmState, FsmTimeout, FsmView, StateTimeout},
  Actor, ActorContext, Kill, PoisonPill, Props,
};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::Clock;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const SPEC_SYSTEM_NAME: &str = "FsmTimerSenderTest";

/// The delay of every timer that a case lets come due on the manual clock.
const DELAY: Duration = Duration::from_millis(40);

#[derive(Clone)]
struct ManualClock(Arc<AtomicU64>);

impl ManualClock {
  fn new() -> Self {
    Self(Arc::new(AtomicU64::new(Duration::from_secs(1).as_nanos() as u64)))
  }

  fn advance(&self, by: Duration) {
    self.0.fetch_add(by.as_nanos() as u64, Ordering::SeqCst);
  }
}

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::SeqCst))
  }
}

type Received<T> = Arc<Mutex<Vec<T>>>;

/// Returns an actor that records every message of type `T` it is sent.
fn recorder<T>(system: &mut ActorSystem, name: &str) -> (ActorRef, Received<T>)
where
  T: Clone + Send + Sync + 'static,
{
  let received: Received<T> = Received::default();
  let sink = received.clone();
  let actor = system.function_ref(name, move |_: Option<&ActorRef>, message: Message| {
    if let Some(value) = message.downcast_ref::<T>() {
      sink.lock().unwrap().push(value.clone());
    }
  });
  (actor, received)
}

/// A system on a manual clock, with a requester that records the name of the
/// type of everything it is sent, and a record of every `DeadLetter`.
struct World {
  system: ActorSystem,
  clock: ManualClock,
  requester: ActorRef,
  requester_received: Received<String>,
  dead: Received<DeadLetter>,
}

impl World {
  fn new() -> Self {
    let clock = ManualClock::new();
    let mut system = ActorSystem::with_setup(
      SPEC_SYSTEM_NAME,
      Arc::new(ChannelBoundary::new()),
      ActorSystemSetup::empty().with_setup(ClockSetup::new(Arc::new(clock.clone()))),
    );
    let (collector, dead) = recorder::<DeadLetter>(&mut system, "collector");
    system.event_stream().subscribe(Some(collector), EventClass::of::<DeadLetter>());
    let requester_received: Received<String> = Received::default();
    let sink = requester_received.clone();
    let requester = system.function_ref("requester", move |_: Option<&ActorRef>, message: Message| {
      sink.lock().unwrap().push(message.display_text());
    });
    Self { system, clock, requester, requester_received, dead }
  }

  fn spawn<F>(&mut self, factory: F) -> ActorRef
  where
    F: Fn(&mut ActorContext<'_>) -> Fsm<u8, u32> + Send + Sync + 'static,
  {
    let machine = self.system.actor_of(Props::with_context(factory));
    self.system.run_until_idle();
    machine
  }

  /// Spawns the machine under a top-level parent, so a stop of it is the
  /// direct `Terminate` of an inner actor (`ActorSystem.scala:977`) and
  /// reaches the mailbox before the mark that waits there.
  fn spawn_child<F>(&mut self, factory: F) -> ActorRef
  where
    F: Fn(&mut ActorContext<'_>) -> Fsm<u8, u32> + Send + Sync + 'static,
  {
    let parent = self.system.actor_of(Props::empty());
    let machine = self
      .system
      .downgrade()
      .try_spawn_child(&parent, Props::with_context(factory), None, SupervisorStrategy::default_strategy())
      .expect("the machine is spawned under the parent");
    self.system.run_until_idle();
    machine
  }

  /// Sends `event` from the requester and delivers everything that follows
  /// without moving the clock.
  fn request<M: Send + Sync + 'static>(&mut self, machine: &ActorRef, event: M) {
    machine.tell(event, self.requester.clone());
    self.system.run_until_idle();
  }

  fn advance(&mut self, by: Duration) {
    self.clock.advance(by);
    self.system.run_until_idle();
  }

  fn requester_received(&self) -> Vec<String> {
    self.requester_received.lock().unwrap().clone()
  }

  fn dead_letters(&self) -> Vec<DeadLetter> {
    self.dead.lock().unwrap().clone()
  }
}

// ---------------------------------------------------------------------------
// A named timer's message stays with the machine, and its sender is the dead
// letters.
// ---------------------------------------------------------------------------

/// The requester's event that starts a timer. It is not a text, so that no
/// state name matches it.
#[derive(Clone, Copy, Debug)]
struct Start;

/// The message of the timer.
#[derive(Clone, Copy, Debug)]
struct Tick;

/// What a state function that handles a timer's message tells the reporter: the
/// `sender()` it saw.
#[derive(Clone)]
struct Processed {
  sender: ActorRef,
}

/// State 0 starts the single timer "tick" on `Start`, and on `Tick` tells the
/// reporter and moves to state 1 without cancelling anything.
fn reporting_machine(context: &mut ActorContext<'_>, reporter: ActorRef, delay: Duration) -> Fsm<u8, u32> {
  let mut fsm = Fsm::new(context);
  fsm.start_with(0, 0);
  fsm.when(0, move |context: &mut ActorContext<'_>, view: &FsmView<u8>, event: &Message, _data: &u32| {
    if event.is::<Start>() {
      view.start_single_timer("tick", Message::new(Tick), delay)?;
      return Ok(Some(FsmState::stay()));
    }
    if event.is::<Tick>() {
      let sender = context.sender();
      context.tell(&reporter, Processed { sender });
      return Ok(Some(FsmState::goto(1)));
    }
    Ok(None)
  });
  fsm.when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, _event: &Message, _data: &u32| {
    Ok(Some(FsmState::stay()))
  });
  fsm
}

/// What one run of `reporting_machine` showed once every delivery was done.
struct NamedDelivery {
  world: World,
  machine: ActorRef,
  reports: Vec<Processed>,
}

/// Starts the timer with `delay` from the requester and runs until the timer's
/// message and everything it caused have been delivered.
fn deliver_named_timer(delay: Duration) -> NamedDelivery {
  let mut world = World::new();
  let (reporter, reports) = recorder::<Processed>(&mut world.system, "reporter");
  let machine = world.spawn(move |context: &mut ActorContext<'_>| reporting_machine(context, reporter.clone(), delay));
  world.request(&machine, Start);
  if !delay.is_zero() {
    assert!(reports.lock().unwrap().is_empty(), "the timer fired before its deadline");
    world.advance(delay);
  }
  let reports = reports.lock().unwrap().clone();
  NamedDelivery { world, machine, reports }
}

fn assert_reported_once(delay: Duration) {
  let delivery = deliver_named_timer(delay);
  assert_eq!(delivery.reports.len(), 1, "the reporter was not told exactly once");
}

fn assert_sender_is_dead_letters(delay: Duration) {
  let delivery = deliver_named_timer(delay);
  let sender = &delivery.reports.first().expect("the state function handled the timer's message").sender;
  assert_eq!(
    sender.path().to_string(),
    delivery.world.system.dead_letters().path().to_string(),
    "the state function saw another sender() for the named timer's message"
  );
  assert!(*sender == delivery.world.system.dead_letters(), "sender() is not the dead letters handle");
}

fn assert_requester_receives_nothing(delay: Duration) {
  let delivery = deliver_named_timer(delay);
  assert_eq!(delivery.reports.len(), 1, "the state function did not handle the timer's message");
  assert_eq!(
    delivery.world.requester_received(),
    Vec::<String>::new(),
    "the requester was sent the named timer's message"
  );
}

/// A forward to the dead letters in place of the requester shows here: the
/// machine would be the sender of a `Tick` that nobody receives.
fn assert_no_dead_letter_tick_from_the_machine(delay: Duration) {
  let mut delivery = deliver_named_timer(delay);
  assert_eq!(delivery.reports.len(), 1, "the state function did not handle the timer's message");
  let ticks_from_the_machine = |world: &World, machine: &ActorRef| {
    world.dead_letters().iter().filter(|letter| letter.sender() == machine && letter.message().is::<Tick>()).count()
  };
  assert_eq!(
    ticks_from_the_machine(&delivery.world, &delivery.machine),
    0,
    "the machine sent the timer's message to the dead letters"
  );

  // The positive control: the record does see such a letter.
  delivery.world.system.dead_letters().tell(Tick, delivery.machine.clone());
  delivery.world.system.run_until_idle();
  assert_eq!(ticks_from_the_machine(&delivery.world, &delivery.machine), 1, "the record misses dead letters");
}

#[test]
fn a_zero_delay_named_timer_is_processed_once() {
  assert_reported_once(Duration::ZERO);
}

#[test]
fn a_zero_delay_named_timer_has_the_dead_letters_as_its_sender() {
  assert_sender_is_dead_letters(Duration::ZERO);
}

#[test]
fn a_zero_delay_named_timer_message_does_not_reach_the_requester() {
  assert_requester_receives_nothing(Duration::ZERO);
}

#[test]
fn a_zero_delay_named_timer_message_is_not_sent_on_to_the_dead_letters() {
  assert_no_dead_letter_tick_from_the_machine(Duration::ZERO);
}

#[test]
fn a_delayed_named_timer_is_processed_once() {
  assert_reported_once(DELAY);
}

#[test]
fn a_delayed_named_timer_has_the_dead_letters_as_its_sender() {
  assert_sender_is_dead_letters(DELAY);
}

#[test]
fn a_delayed_named_timer_message_does_not_reach_the_requester() {
  assert_requester_receives_nothing(DELAY);
}

#[test]
fn a_delayed_named_timer_message_is_not_sent_on_to_the_dead_letters() {
  assert_no_dead_letter_tick_from_the_machine(DELAY);
}

// ---------------------------------------------------------------------------
// One accepted named mark is one call of a state function.
// ---------------------------------------------------------------------------

/// The timer's message is the text `1`, which also reads as the name of the
/// state the machine moves to when it handles it. Each state tells the
/// reporter when it sees the text.
fn state_naming_machine(context: &mut ActorContext<'_>, reporter: ActorRef) -> Fsm<u8, u32> {
  let mut fsm = Fsm::new(context);
  fsm.with_state_display();
  fsm.start_with(0, 0);
  let from_zero = reporter.clone();
  fsm.when(0, move |context: &mut ActorContext<'_>, view: &FsmView<u8>, event: &Message, _data: &u32| {
    let Some(&received) = event.downcast_ref::<&'static str>() else {
      return Ok(None);
    };
    match received {
      | "arm" => {
        view.start_single_timer("named", Message::new("1"), DELAY)?;
        Ok(Some(FsmState::stay()))
      },
      | "1" => {
        context.tell(&from_zero, "seen in 0");
        Ok(Some(FsmState::goto(1)))
      },
      | _ => Ok(None),
    }
  });
  fsm.when(1, move |context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, _data: &u32| {
    if event.downcast_ref::<&'static str>() == Some(&"1") {
      context.tell(&reporter, "seen in 1");
    }
    Ok(Some(FsmState::stay()))
  });
  fsm
}

#[test]
fn a_named_timer_message_that_names_the_next_state_is_handled_once() {
  let mut world = World::new();
  let (reporter, reports) = recorder::<&'static str>(&mut world.system, "reporter");
  let machine = world.spawn(move |context: &mut ActorContext<'_>| state_naming_machine(context, reporter.clone()));
  world.request(&machine, "arm");

  world.advance(DELAY);
  assert_eq!(*reports.lock().unwrap(), ["seen in 0"], "the timer's message was not handed over exactly once");

  // The positive control: the machine is in state 1, whose function reports
  // the same text when an ordinary message carries it.
  world.request(&machine, "1");
  assert_eq!(reports.lock().unwrap().last(), Some(&"seen in 1"));
}

// ---------------------------------------------------------------------------
// A mark of an old generation is dropped.
// ---------------------------------------------------------------------------

/// On `Start` the machine starts "named" with no delay, cancels it, and starts
/// it again with `DELAY` and another message, and tells nobody. It sets
/// `started` instead, which makes no work for any actor. It tells the reporter
/// every text it is handed afterwards.
fn restarting_timer_machine(
  context: &mut ActorContext<'_>,
  reporter: ActorRef,
  started: Arc<AtomicBool>,
) -> Fsm<u8, u32> {
  let mut fsm = Fsm::new(context);
  fsm.start_with(0, 0);
  fsm.when(0, move |context: &mut ActorContext<'_>, view: &FsmView<u8>, event: &Message, _data: &u32| {
    if event.is::<Start>() {
      view.start_single_timer("named", Message::new("old"), Duration::ZERO)?;
      view.cancel_timer("named");
      view.start_single_timer("named", Message::new("new"), DELAY)?;
      started.store(true, Ordering::SeqCst);
      return Ok(Some(FsmState::stay()));
    }
    let Some(&text) = event.downcast_ref::<&'static str>() else {
      return Ok(None);
    };
    context.tell(&reporter, text);
    Ok(Some(FsmState::stay()))
  });
  fsm
}

// The auxiliary check of FSMTimingSpec "A Finite State Machine" must
// "correctly cancel a named timer" (`:102-113`, state function `:237-251`),
// which waits for `mailbox.hasMessages` before it cancels. It is not a port of
// that case: the zero delay queues the old mark, and the manual clock holds the
// new timer back.
#[test]
fn a_queued_mark_of_a_cancelled_named_timer_does_not_deliver_the_new_timer() {
  let mut world = World::new();
  let (reporter, reports) = recorder::<&'static str>(&mut world.system, "reporter");
  let started = Arc::new(AtomicBool::new(false));
  let flag = started.clone();
  let machine = world
    .spawn(move |context: &mut ActorContext<'_>| restarting_timer_machine(context, reporter.clone(), flag.clone()));
  assert!(!world.system.run_one(), "the machine had work before the start");

  machine.tell(Start, world.requester.clone());
  assert!(world.system.run_one(), "the start was not delivered");
  assert!(started.load(Ordering::SeqCst), "the first delivery was not the start");

  // The clock has not moved, and the start made no work but the old mark.
  assert!(world.system.run_one(), "the mark of the cancelled timer was not queued");
  assert!(!world.system.run_one(), "more than the old mark was queued");
  assert_eq!(*reports.lock().unwrap(), Vec::<&str>::new(), "an old mark delivered a message before the deadline");
  assert_eq!(world.requester_received(), Vec::<String>::new(), "an old mark reached the requester");

  world.advance(DELAY);
  assert_eq!(*reports.lock().unwrap(), ["new"], "the new timer did not deliver its message exactly once");
  assert_eq!(world.requester_received(), Vec::<String>::new(), "the requester was sent the new timer's message");
}

/// On `Start` the machine starts "named" with no delay and cancels it at once.
fn cancelling_timer_machine(context: &mut ActorContext<'_>, message: Message) -> Fsm<u8, u32> {
  let mut fsm = Fsm::new(context);
  fsm.start_with(0, 0);
  fsm.when(0, move |_context: &mut ActorContext<'_>, view: &FsmView<u8>, event: &Message, _data: &u32| {
    if event.is::<Start>() {
      view.start_single_timer("named", message.clone(), Duration::ZERO)?;
      view.cancel_timer("named");
    }
    Ok(Some(FsmState::stay()))
  });
  fsm
}

// A message that the cell of an actor handles itself goes out without the
// timer's mark (`FSM.scala:141-145`). Nothing tells the machine to drop it once it
// waits in the mailbox, so the cancel comes too late.
#[test]
fn a_queued_message_for_the_cell_outlives_the_cancel_of_its_timer() {
  for message in [Message::new(PoisonPill), Message::new(Kill)] {
    let mut world = World::new();
    let name = message.display_text();
    let machine = world.spawn(move |context: &mut ActorContext<'_>| cancelling_timer_machine(context, message.clone()));
    world.request(&machine, Start);
    assert!(world.system.is_actor_terminated(&machine), "the {name} of the cancelled timer did not end the machine");
  }
}

// ---------------------------------------------------------------------------
// The state timer is the machine's own.
// ---------------------------------------------------------------------------

/// On `Start` state 0 moves to state 1 with a state timeout of `timeout`. State
/// 1 tells the reporter the `sender()` of its `StateTimeout`.
fn state_timeout_machine(context: &mut ActorContext<'_>, reporter: ActorRef, timeout: Duration) -> Fsm<u8, u32> {
  let mut fsm = Fsm::new(context);
  fsm.start_with(0, 0);
  fsm.when(0, move |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, _data: &u32| {
    Ok(event.is::<Start>().then(|| FsmState::goto(1).for_max(FsmTimeout::After(timeout))))
  });
  fsm.when(1, move |context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, _data: &u32| {
    if event.is::<StateTimeout>() {
      let sender = context.sender();
      context.tell(&reporter, Processed { sender });
      return Ok(Some(FsmState::goto(0)));
    }
    Ok(None)
  });
  fsm
}

fn assert_state_timeout_sender_is_the_machine(timeout: Duration) {
  let mut world = World::new();
  let (reporter, reports) = recorder::<Processed>(&mut world.system, "reporter");
  let machine =
    world.spawn(move |context: &mut ActorContext<'_>| state_timeout_machine(context, reporter.clone(), timeout));
  world.request(&machine, Start);
  if !timeout.is_zero() {
    assert!(reports.lock().unwrap().is_empty(), "the state timeout fired before its deadline");
    world.advance(timeout);
  }

  let reports = reports.lock().unwrap().clone();
  assert_eq!(reports.len(), 1, "the state timeout did not fire exactly once");
  assert_eq!(reports[0].sender.path().to_string(), machine.path().to_string());
  assert!(reports[0].sender == machine, "sender() is not the machine itself");
  assert_eq!(world.requester_received(), Vec::<String>::new());
}

#[test]
fn a_zero_state_timeout_has_the_machine_as_its_sender() {
  assert_state_timeout_sender_is_the_machine(Duration::ZERO);
}

#[test]
fn a_delayed_state_timeout_has_the_machine_as_its_sender() {
  assert_state_timeout_sender_is_the_machine(DELAY);
}

// ---------------------------------------------------------------------------
// #377: the sender of a timer mark that is still queued when the machine stops.
// ---------------------------------------------------------------------------

/// Sends `Start` to `machine`, whose handler queues exactly one timer mark,
/// stops the machine before the mark is handled, and returns the one dead
/// letter addressed to it.
fn dead_letter_of_the_queued_mark(world: &mut World, machine: &ActorRef) -> DeadLetter {
  machine.tell(Start, world.requester.clone());
  assert!(world.system.run_one(), "the start was not delivered");
  assert!(world.system.await_envelope(Duration::ZERO), "no mark was queued behind the start");
  assert!(world.dead_letters().is_empty(), "a dead letter came before the stop");

  world.system.stop(machine);
  world.system.run_until_idle();
  assert!(world.system.is_actor_terminated(machine));

  let mut letters: Vec<DeadLetter> =
    world.dead_letters().into_iter().filter(|letter| letter.recipient() == machine).collect();
  assert_eq!(letters.len(), 1, "the queued mark did not become one dead letter");
  assert!(!letters[0].message().is::<Start>(), "the start was still queued at the stop");
  letters.remove(0)
}

#[test]
fn a_named_mark_queued_at_the_stop_is_a_dead_letter_from_the_dead_letters() {
  let mut world = World::new();
  let (reporter, reports) = recorder::<Processed>(&mut world.system, "reporter");
  let machine = world
    .spawn_child(move |context: &mut ActorContext<'_>| reporting_machine(context, reporter.clone(), Duration::ZERO));

  let letter = dead_letter_of_the_queued_mark(&mut world, &machine);

  assert!(reports.lock().unwrap().is_empty(), "the mark was handled before the stop");
  assert_eq!(letter.sender().path().to_string(), world.system.dead_letters().path().to_string());
  assert!(*letter.sender() == world.system.dead_letters(), "the sender is not the dead letters handle");
}

#[test]
fn a_state_timeout_mark_queued_at_the_stop_is_a_dead_letter_from_the_machine() {
  let mut world = World::new();
  let (reporter, reports) = recorder::<Processed>(&mut world.system, "reporter");
  let machine = world.spawn_child(move |context: &mut ActorContext<'_>| {
    state_timeout_machine(context, reporter.clone(), Duration::ZERO)
  });

  let letter = dead_letter_of_the_queued_mark(&mut world, &machine);

  assert!(reports.lock().unwrap().is_empty(), "the mark was handled before the stop");
  assert_eq!(letter.sender().path().to_string(), machine.path().to_string());
  assert!(*letter.sender() == machine, "the sender is not the machine itself");
}

struct ClockAdvancingChild {
  clock: ManualClock,
  advance_by: Duration,
  stopped: Arc<AtomicBool>,
}

impl Actor for ClockAdvancingChild {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.clock.advance(self.advance_by);
    self.stopped.store(true, Ordering::SeqCst);
    Ok(())
  }
}

/// On `Start` state 0 arms both a single named timer and a state timeout with
/// `delay`, and moves to state 1. State 1 reports any timer message it handles.
fn named_and_state_timeout_machine(
  context: &mut ActorContext<'_>,
  reporter: ActorRef,
  delay: Duration,
) -> Fsm<u8, u32> {
  let mut fsm = Fsm::new(context);
  fsm.start_with(0, 0);
  fsm.when(0, move |_context: &mut ActorContext<'_>, view: &FsmView<u8>, event: &Message, _data: &u32| {
    if event.is::<Start>() {
      view.start_single_timer("tick", Message::new(Tick), delay)?;
      return Ok(Some(FsmState::goto(1).for_max(FsmTimeout::After(delay))));
    }
    Ok(None)
  });
  fsm.when(1, move |context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, _data: &u32| {
    if event.is::<Tick>() || event.is::<StateTimeout>() {
      let sender = context.sender();
      context.tell(&reporter, Processed { sender });
      return Ok(Some(FsmState::stay()));
    }
    Ok(None)
  });
  fsm
}

/// On `Start` state 0 spawns a child that advances `clock` by `delay` in its
/// `post_stop`, arms both a named timer and a state timeout with `delay`, and
/// moves to state 1.
fn child_owning_timer_machine(
  context: &mut ActorContext<'_>,
  reporter: ActorRef,
  clock: ManualClock,
  delay: Duration,
  child_stopped: Arc<AtomicBool>,
) -> Fsm<u8, u32> {
  let mut fsm = Fsm::new(context);
  fsm.start_with(0, 0);
  fsm.when(0, move |context: &mut ActorContext<'_>, view: &FsmView<u8>, event: &Message, _data: &u32| {
    if event.is::<Start>() {
      let child_clock = clock.clone();
      let stopped = child_stopped.clone();
      let _child = context
        .actor_of(
          Props::new(move || ClockAdvancingChild {
            clock: child_clock.clone(),
            advance_by: delay,
            stopped: stopped.clone(),
          }),
          "child",
        )
        .expect("the child spawns");
      view.start_single_timer("tick", Message::new(Tick), delay)?;
      return Ok(Some(FsmState::goto(1).for_max(FsmTimeout::After(delay))));
    }
    Ok(None)
  });
  fsm.when(1, move |context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, _data: &u32| {
    if event.is::<Tick>() || event.is::<StateTimeout>() {
      let sender = context.sender();
      context.tell(&reporter, Processed { sender });
      return Ok(Some(FsmState::stay()));
    }
    Ok(None)
  });
  fsm
}

#[derive(Clone, Copy)]
enum RepeatingMode {
  FixedDelay,
  FixedRate,
}

/// On `Start` state 0 starts a repeating named timer with `delay` in `mode`.
fn repeating_timer_machine(
  context: &mut ActorContext<'_>,
  reporter: ActorRef,
  delay: Duration,
  mode: RepeatingMode,
) -> Fsm<u8, u32> {
  let mut fsm = Fsm::new(context);
  fsm.start_with(0, 0);
  fsm.when(0, move |context: &mut ActorContext<'_>, view: &FsmView<u8>, event: &Message, _data: &u32| {
    if event.is::<Start>() {
      match mode {
        | RepeatingMode::FixedDelay => view.start_timer_with_fixed_delay("tick", Message::new(Tick), delay)?,
        | RepeatingMode::FixedRate => view.start_timer_at_fixed_rate("tick", Message::new(Tick), delay)?,
      }
      return Ok(Some(FsmState::stay()));
    }
    if event.is::<Tick>() {
      let sender = context.sender();
      context.tell(&reporter, Processed { sender });
      return Ok(Some(FsmState::stay()));
    }
    Ok(None)
  });
  fsm
}

fn assert_distinct_named_and_state_dead_letters(world: &World, machine: &ActorRef) {
  let letters: Vec<DeadLetter> =
    world.dead_letters().into_iter().filter(|letter| letter.recipient() == machine).collect();
  assert_eq!(letters.len(), 2, "expected one named mark and one state timeout mark in dead letters");
  assert!(letters.iter().all(|letter| !letter.message().is::<Start>()), "Start was still queued at the stop");

  let dead_letters = world.system.dead_letters();
  let from_dead_letters = letters.iter().filter(|letter| *letter.sender() == dead_letters).count();
  let from_machine = letters.iter().filter(|letter| *letter.sender() == *machine).count();
  assert_eq!(from_dead_letters, 1, "expected exactly one dead letter with deadLetters as sender");
  assert_eq!(from_machine, 1, "expected exactly one dead letter with the machine as sender");
}

#[test]
fn queued_named_and_state_timeout_marks_keep_distinct_dead_letter_senders_on_stop() {
  let mut world = World::new();
  let (reporter, reports) = recorder::<Processed>(&mut world.system, "reporter");
  let machine = world.spawn_child(move |context: &mut ActorContext<'_>| {
    named_and_state_timeout_machine(context, reporter.clone(), Duration::ZERO)
  });

  machine.tell(Start, world.requester.clone());
  assert!(world.system.run_one(), "the start was not delivered");
  assert!(world.system.await_envelope(Duration::ZERO), "no marks were queued behind the start");
  assert!(world.dead_letters().is_empty(), "a dead letter came before the stop");

  world.system.stop(&machine);
  world.system.run_until_idle();
  assert!(world.system.is_actor_terminated(&machine));

  assert!(reports.lock().unwrap().is_empty(), "a mark was handled before the stop");
  assert_eq!(world.requester_received(), Vec::<String>::new());
  assert_distinct_named_and_state_dead_letters(&world, &machine);
}

#[test]
fn delayed_marks_firing_while_waiting_for_child_stop_keep_distinct_dead_letter_senders() {
  let mut world = World::new();
  let (reporter, reports) = recorder::<Processed>(&mut world.system, "reporter");
  let child_stopped = Arc::new(AtomicBool::new(false));
  let clock = world.clock.clone();
  let stopped_for_fsm = child_stopped.clone();
  let machine = world.spawn(move |context: &mut ActorContext<'_>| {
    child_owning_timer_machine(context, reporter.clone(), clock.clone(), DELAY, stopped_for_fsm.clone())
  });

  world.request(&machine, Start);
  assert!(!child_stopped.load(Ordering::SeqCst), "the child stopped before the parent");
  assert!(reports.lock().unwrap().is_empty(), "a delayed timer fired before its deadline");
  assert!(world.dead_letters().is_empty(), "a dead letter came before the stop");

  world.system.stop(&machine);
  world.system.run_until_idle();
  assert!(child_stopped.load(Ordering::SeqCst), "the child did not run post_stop");
  assert!(world.system.is_actor_terminated(&machine));

  assert!(reports.lock().unwrap().is_empty(), "a mark was handled while stopping");
  assert_eq!(world.requester_received(), Vec::<String>::new());
  assert_distinct_named_and_state_dead_letters(&world, &machine);
}

fn assert_repeating_named_mark_dead_letter_sender(mode: RepeatingMode) {
  let mut world = World::new();
  let (reporter, reports) = recorder::<Processed>(&mut world.system, "reporter");
  let machine = world
    .spawn_child(move |context: &mut ActorContext<'_>| repeating_timer_machine(context, reporter.clone(), DELAY, mode));

  world.request(&machine, Start);
  assert!(reports.lock().unwrap().is_empty(), "the repeating timer fired before its deadline");
  assert!(world.dead_letters().is_empty(), "a dead letter came before the stop");

  world.clock.advance(DELAY);
  world.system.stop(&machine);
  world.system.run_until_idle();
  assert!(world.system.is_actor_terminated(&machine));

  assert!(reports.lock().unwrap().is_empty(), "the queued repeating mark was handled before the stop");
  assert_eq!(world.requester_received(), Vec::<String>::new());
  let letters: Vec<DeadLetter> =
    world.dead_letters().into_iter().filter(|letter| letter.recipient() == &machine).collect();
  assert_eq!(letters.len(), 1, "the queued repeating mark did not become one dead letter");
  assert_eq!(letters[0].sender().path().to_string(), world.system.dead_letters().path().to_string());
  assert!(*letters[0].sender() == world.system.dead_letters(), "the sender is not the dead letters handle");
}

#[test]
fn a_fixed_delay_named_mark_queued_before_stop_is_a_dead_letter_from_the_dead_letters() {
  assert_repeating_named_mark_dead_letter_sender(RepeatingMode::FixedDelay);
}

#[test]
fn a_fixed_rate_named_mark_queued_before_stop_is_a_dead_letter_from_the_dead_letters() {
  assert_repeating_named_mark_dead_letter_sender(RepeatingMode::FixedRate);
}

// ---------------------------------------------------------------------------
// Timers that fire after the actor has stopped (#562): a state timeout was
// scheduled with implicit `self` (`FSM.scala:901-904`, `Actor.scala:518`), so
// its `DeadLetter` carries the machine as sender; a named timer was scheduled
// without a sender (`FSM.scala:141-151`), so its `DeadLetter` carries
// `deadLetters` as sender and a repeating named timer does not reschedule.
// ---------------------------------------------------------------------------

/// Wraps an `Fsm` and forwards `pre_start` and `receive` without forwarding
/// `post_stop_with_context`, mirroring a Pekko subclass that overrides
/// `postStop()` without calling `super.postStop()` (`FSM.scala:917-931`).
struct UnforwardedPostStopWrapper {
  fsm: Fsm<u8, u32>,
}

impl Actor for UnforwardedPostStopWrapper {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.fsm.pre_start(context)
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.fsm.receive(context, message)
  }
}

#[test]
fn post_stop_firing_state_and_named_timers_keep_distinct_dead_letter_senders() {
  let mut world = World::new();
  let (reporter, reports) = recorder::<Processed>(&mut world.system, "reporter");
  let actor = world.system.actor_of(Props::with_context(move |context| UnforwardedPostStopWrapper {
    fsm: named_and_state_timeout_machine(context, reporter.clone(), DELAY),
  }));
  world.system.run_until_idle();

  world.request(&actor, Start);
  assert!(reports.lock().unwrap().is_empty(), "a delayed timer fired before its deadline");
  assert!(world.dead_letters().is_empty(), "a dead letter came before the stop");

  world.system.stop(&actor);
  world.system.run_until_idle();
  assert!(world.system.is_actor_terminated(&actor));
  assert!(world.dead_letters().is_empty(), "a dead letter came before the deadlines elapsed");

  world.advance(DELAY);

  assert!(reports.lock().unwrap().is_empty(), "a timer fired into a stopped actor");
  assert_eq!(world.requester_received(), Vec::<String>::new());
  assert_distinct_named_and_state_dead_letters(&world, &actor);
}

fn assert_post_stop_repeating_named_timer_delivers_once_from_dead_letters(mode: RepeatingMode) {
  let mut world = World::new();
  let (reporter, reports) = recorder::<Processed>(&mut world.system, "reporter");
  let actor = world.system.actor_of(Props::with_context(move |context| UnforwardedPostStopWrapper {
    fsm: repeating_timer_machine(context, reporter.clone(), DELAY, mode),
  }));
  world.system.run_until_idle();

  world.request(&actor, Start);
  world.system.stop(&actor);
  world.system.run_until_idle();
  assert!(world.system.is_actor_terminated(&actor));
  assert!(world.dead_letters().is_empty(), "a dead letter came before the deadline elapsed");

  world.advance(DELAY);
  world.advance(DELAY);

  assert!(reports.lock().unwrap().is_empty(), "the repeating timer ran after stop");
  let letters: Vec<DeadLetter> =
    world.dead_letters().into_iter().filter(|letter| letter.recipient() == &actor).collect();
  assert_eq!(letters.len(), 1, "a repeating timer rescheduled after stop");
  assert!(*letters[0].sender() == world.system.dead_letters(), "the sender is not the dead letters handle");
}

#[test]
fn post_stop_firing_fixed_delay_named_timer_delivers_once_from_dead_letters() {
  assert_post_stop_repeating_named_timer_delivers_once_from_dead_letters(RepeatingMode::FixedDelay);
}

#[test]
fn post_stop_firing_fixed_rate_named_timer_delivers_once_from_dead_letters() {
  assert_post_stop_repeating_named_timer_delivers_once_from_dead_letters(RepeatingMode::FixedRate);
}

// ---------------------------------------------------------------------------
// #492: repeating named timers keep the dead letters as sender after re-arming.
// ---------------------------------------------------------------------------

/// On `Start` state 0 starts a repeating named timer with `delay` in `mode`,
/// reports `context.sender()` on each `Tick`, and cancels the timer on the
/// third `Tick`.
fn cancelling_repeating_timer_machine(
  context: &mut ActorContext<'_>,
  reporter: ActorRef,
  delay: Duration,
  mode: RepeatingMode,
) -> Fsm<u8, u32> {
  let mut fsm = Fsm::new(context);
  fsm.start_with(0, 0);
  fsm.when(0, move |context: &mut ActorContext<'_>, view: &FsmView<u8>, event: &Message, data: &u32| {
    if event.is::<Start>() {
      match mode {
        | RepeatingMode::FixedDelay => view.start_timer_with_fixed_delay("tick", Message::new(Tick), delay)?,
        | RepeatingMode::FixedRate => view.start_timer_at_fixed_rate("tick", Message::new(Tick), delay)?,
      }
      return Ok(Some(FsmState::stay()));
    }
    if event.is::<Tick>() {
      let sender = context.sender();
      context.tell(&reporter, Processed { sender });
      let count = data + 1;
      if count >= 3 {
        view.cancel_timer("tick");
      }
      return Ok(Some(FsmState::stay().using(count)));
    }
    Ok(None)
  });
  fsm
}

fn assert_repeating_named_timer_keeps_dead_letters_sender(mode: RepeatingMode) {
  let mut world = World::new();
  let (reporter, reports) = recorder::<Processed>(&mut world.system, "reporter");
  let machine = world.spawn(move |context: &mut ActorContext<'_>| {
    cancelling_repeating_timer_machine(context, reporter.clone(), DELAY, mode)
  });
  let dead_letters = world.system.dead_letters();

  world.request(&machine, Start);
  assert!(reports.lock().unwrap().is_empty(), "the repeating timer fired before its first deadline");

  for expected_count in 1..=3 {
    world.advance(DELAY);
    let snapshot = reports.lock().unwrap().clone();
    assert_eq!(snapshot.len(), expected_count, "expected {expected_count} reports after {expected_count} intervals");
    let sender = &snapshot[expected_count - 1].sender;
    assert_eq!(
      sender.path().to_string(),
      dead_letters.path().to_string(),
      "tick #{expected_count} saw another sender() for the repeating named timer"
    );
    assert!(*sender == dead_letters, "tick #{expected_count} sender() is not the dead letters handle");
  }

  world.advance(DELAY);
  world.advance(DELAY);
  assert_eq!(reports.lock().unwrap().len(), 3, "the repeating timer kept firing after cancellation");
  assert_eq!(
    world.requester_received(),
    Vec::<String>::new(),
    "the requester was sent the repeating named timer's message"
  );
  let ticks_from_the_machine =
    world.dead_letters().iter().filter(|letter| letter.sender() == &machine && letter.message().is::<Tick>()).count();
  assert_eq!(ticks_from_the_machine, 0, "the machine sent a repeating timer Tick to the dead letters");
}

#[test]
fn a_fixed_delay_named_timer_keeps_the_dead_letters_as_its_sender_after_rearming() {
  assert_repeating_named_timer_keeps_dead_letters_sender(RepeatingMode::FixedDelay);
}

#[test]
fn a_fixed_rate_named_timer_keeps_the_dead_letters_as_its_sender_after_rearming() {
  assert_repeating_named_timer_keeps_dead_letters_sender(RepeatingMode::FixedRate);
}
