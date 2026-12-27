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

//! What an FSM gets of a message that one of its timers brings.
//!
//! The timer sends an `AutoReceivedMessage` without its envelope
//! (`FSM.scala:141-145`), so the cell handles it before the FSM sees it. The
//! steps are what Apache Pekko 2.0.0 did.

use fraktor_actor_kernel::kernel::actor::setup::ClockSetup;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::fsm::{Fsm, FsmState, FsmView};
use fraktor_actor_kernel::kernel::actor::scheduler::{ScheduleError, Scheduler};
use fraktor_actor_kernel::kernel::actor::setup::SchedulerSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props, Terminated};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::Clock;
use fraktor_testkit::manual_scheduler::ManualScheduler;

use crate::scene::{listen, quiet_setup, Journal};

const PERIOD: Duration = Duration::from_secs(1);

/// Starts the timer `tick`, which brings the message.
type Start = fn(&FsmView<()>, Message) -> Result<(), ScheduleError>;

/// The name of a timer, how it starts, and how often it brings its message in
/// two periods.
type Timer = (&'static str, Start, usize);

const TIMERS: [Timer; 4] = [
  ("single, at once", |view, message| view.start_single_timer("tick", message, Duration::ZERO), 1),
  ("single", |view, message| view.start_single_timer("tick", message, PERIOD), 1),
  ("with fixed delay", |view, message| view.start_timer_with_fixed_delay("tick", message, PERIOD), 2),
  ("at fixed rate", |view, message| view.start_timer_at_fixed_rate("tick", message, PERIOD), 2),
];

#[derive(Clone, Default)]
struct ManualClock(Arc<Mutex<Duration>>);

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    *self.0.lock().unwrap()
  }
}

struct Target;

impl Actor for Target {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// Watches the target for `watch`, keeps its `Terminated`, starts a timer that
/// brings it again for `start`, and notes whether that one is active for
/// `active?`.
fn machine(
  context: &mut ActorContext<'_>,
  journal: &Arc<Journal>,
  target: &ActorRef,
  start: Start,
) -> Fsm<(), Option<Message>> {
  let (journal, target) = (Arc::clone(journal), target.clone());
  let mut fsm = Fsm::new(context);
  fsm.start_with((), None);
  fsm.when((), move |context: &mut ActorContext<'_>, view: &FsmView<()>, event: &Message, kept: &Option<Message>| {
    if event.is::<Terminated>() {
      journal.note("event Terminated");
      return Ok(Some(FsmState::stay().using(Some(event.clone()))));
    }
    let Some(&received) = event.downcast_ref::<&'static str>() else {
      return Ok(None);
    };
    match received {
      | "watch" => {
        context.watch(&target).expect("a first watch is accepted");
      },
      | "start" => start(view, kept.clone().expect("the target has stopped"))?,
      | _ => journal.note(format!("active {}", view.is_timer_active("tick"))),
    }
    Ok(Some(FsmState::stay()))
  });
  fsm.initialize(context).expect("the machine enters its first state");
  fsm
}

/// Checks that the cell of an FSM in `system` logs and drops the `Terminated`
/// each time that the timer brings it. `wait` lets one period pass.
#[track_caller]
fn drops_each((name, start, times): Timer, mut system: ActorSystem, wait: impl Fn()) {
  let journal = Arc::new(Journal::default());
  let target = system.actor_of(Props::new(|| Target));
  let fsm = system.actor_of(Props::with_context({
    let (journal, target) = (Arc::clone(&journal), target.clone());
    move |context: &mut ActorContext<'_>| machine(context, &journal, &target, start)
  }));
  listen(&mut system, &journal, fsm.path().to_string());
  fsm.tell("watch", system.dead_letters());
  system.run_until_idle();
  system.stop(&target);
  system.run_until_idle();
  assert_eq!(journal.take(), [format!("log Terminated({target}),{target}"), "event Terminated".into()], "{name}");

  fsm.tell("start", system.dead_letters());
  system.run_until_idle();
  for _ in 0..2 {
    wait();
    system.run_until_idle();
  }
  fsm.tell("active?", system.dead_letters());
  system.run_until_idle();

  let mut steps = vec![format!("log Terminated({target}),{}", system.dead_letters()); times];
  steps.push("active true".into());
  assert_eq!(journal.take(), steps, "{name}");
  drop(system.terminate());
  system.run_until_idle();
}

#[test]
fn the_cell_drops_the_terminated_that_a_timer_of_an_fsm_brings() {
  for timer in TIMERS {
    let clock = ManualClock::default();
    let setup = quiet_setup().with_setup(ClockSetup::new(Arc::new(clock.clone())));
    let system = ActorSystem::with_setup("fsmTimer", Arc::new(ChannelBoundary::new()), setup);
    drops_each(timer, system, || *clock.0.lock().unwrap() += PERIOD);
  }
}

#[test]
fn the_cell_drops_the_terminated_that_an_injected_scheduler_brings_to_an_fsm() {
  for timer in TIMERS {
    let scheduler = Arc::new(ManualScheduler::new());
    let setup = quiet_setup().with_setup(SchedulerSetup::new({
      let scheduler = Arc::clone(&scheduler);
      move |_, _, _| Arc::clone(&scheduler) as Arc<dyn Scheduler>
    }));
    let system = ActorSystem::with_setup("fsmTimer", Arc::new(ChannelBoundary::new()), setup);
    drops_each(timer, system, || scheduler.time_passes(PERIOD));
  }
}
