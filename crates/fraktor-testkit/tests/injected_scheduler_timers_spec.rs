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

//! Verifies that receive timeouts and internal executor timers (FSM timers,
//! scatter-gather deadlines) run through the [`Scheduler`] installed via
//! [`SchedulerSetup`] (issue #575), so under [`ManualScheduler`] they fire
//! only when [`ManualScheduler::time_passes`] advances past their delay.

use core::time::Duration;
use std::sync::{
  atomic::{AtomicUsize, Ordering},
  Arc, Mutex,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::scheduler::Scheduler;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, SchedulerSetup};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{
  Actor, ActorContext, Fsm, FsmState, FsmTimeout, FsmView, NotInfluenceReceiveTimeout, PoolKind, Props, ReceiveTimeout,
  ReceiveTimeoutSetting, RouterConfig, StateTimeout, Status,
};
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::{Envelope, Message};
use fraktor_actor_kernel::kernel::routing::{AddRoutee, AskTimeoutException, Routee};
use fraktor_actor_port::Clock;
use fraktor_testkit::manual_scheduler::ManualScheduler;

#[derive(Default)]
struct ControlledClock(Mutex<Duration>);
impl ControlledClock {
  fn advance(&self, by: Duration) {
    let mut now = self.0.lock().unwrap();
    *now = now.saturating_add(by);
  }
}
impl Clock for ControlledClock {
  fn monotonic(&self) -> Duration {
    *self.0.lock().unwrap()
  }
}

struct ClocklessBoundary(ChannelBoundary);
impl ShardBoundary for ClocklessBoundary {
  fn monotonic_time(&self) -> Option<Duration> {
    None
  }
  fn post(&self, envelope: Envelope) {
    self.0.post(envelope);
  }
  fn poll(&self) -> Option<Envelope> {
    self.0.poll()
  }
  fn close(&self) {
    self.0.close();
  }
}

fn manual_system(name: &str) -> (ActorSystem, Arc<ManualScheduler>, Arc<ControlledClock>) {
  let manual = Arc::new(ManualScheduler::new());
  let installed = Arc::clone(&manual);
  let setup =
    ActorSystemSetup::empty().with_setup(SchedulerSetup::new(move || Arc::clone(&installed) as Arc<dyn Scheduler>));
  let mut system = ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup);
  let clock = Arc::new(ControlledClock::default());
  system.set_clock(Arc::clone(&clock) as Arc<dyn Clock>);
  (system, manual, clock)
}

#[derive(Clone, Copy)]
struct TransparentTick;
impl NotInfluenceReceiveTimeout for TransparentTick {}

#[derive(Clone, Copy)]
struct SetTimeoutCmd(ReceiveTimeoutSetting);
#[derive(Clone, Copy)]
struct RegularTick;
#[derive(Clone, Copy)]
struct StopSelf;

struct TimeoutRecorder {
  initial: ReceiveTimeoutSetting,
  timeouts: Arc<Mutex<Vec<(Duration, bool)>>>,
}

impl Actor for TimeoutRecorder {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.set_receive_timeout(self.initial);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(timeout) = message.downcast_ref::<ReceiveTimeout>() {
      let is_no_sender = context.sender() == context.self_ref().no_sender();
      self.timeouts.lock().unwrap().push((timeout.timeout(), is_no_sender));
    } else if let Some(&SetTimeoutCmd(setting)) = message.downcast_ref::<SetTimeoutCmd>() {
      context.set_receive_timeout(setting);
    } else if message.is::<StopSelf>() {
      let me = context.self_ref();
      context.stop(&me);
    }
    Ok(())
  }
}

#[test]
fn receive_timeout_fires_only_on_manual_time_passes_and_respects_reschedule_and_cancel() {
  let (mut system, manual, clock) = manual_system("InjectedReceiveTimeout");
  system.register_not_influence_receive_timeout::<TransparentTick>();
  let timeouts = Arc::new(Mutex::new(Vec::new()));
  let recorded = Arc::clone(&timeouts);
  let delay = Duration::from_millis(50);
  let actor = system.actor_of(Props::new(move || TimeoutRecorder {
    initial: ReceiveTimeoutSetting::Finite(delay),
    timeouts: Arc::clone(&recorded),
  }));
  let step = |sys: &mut ActorSystem, ms: u64| {
    manual.time_passes(Duration::from_millis(ms));
    sys.run_until_idle();
  };
  system.run_until_idle();

  clock.advance(Duration::from_secs(10));
  system.run_until_idle();
  assert!(timeouts.lock().unwrap().is_empty());
  step(&mut system, 49);
  assert!(timeouts.lock().unwrap().is_empty());
  step(&mut system, 1);
  assert_eq!(*timeouts.lock().unwrap(), vec![(delay, true)]);

  // Influencing message cancels and reschedules; non-influencing preserves deadline.
  step(&mut system, 30);
  actor.tell(RegularTick, actor.no_sender());
  system.run_until_idle();
  step(&mut system, 30);
  assert_eq!(timeouts.lock().unwrap().len(), 1);
  actor.tell(TransparentTick, actor.no_sender());
  system.run_until_idle();
  step(&mut system, 20);
  assert_eq!(timeouts.lock().unwrap().len(), 2);

  // Undefined, Infinite, and actor stop cancel pending tasks.
  for setting in [ReceiveTimeoutSetting::Undefined, ReceiveTimeoutSetting::Infinite] {
    actor.tell(SetTimeoutCmd(setting), actor.no_sender());
    system.run_until_idle();
    step(&mut system, 100);
    assert_eq!(timeouts.lock().unwrap().len(), 2);
    actor.tell(SetTimeoutCmd(ReceiveTimeoutSetting::Finite(delay)), actor.no_sender());
    system.run_until_idle();
  }
  actor.tell(StopSelf, actor.no_sender());
  system.run_until_idle();
  step(&mut system, 100);
  assert_eq!(timeouts.lock().unwrap().len(), 2);
  system.terminate_and_run();

  // Finite receive timeout also works without a monotonic clock when a custom scheduler is installed.
  let clockless_manual = Arc::new(ManualScheduler::new());
  let installed = Arc::clone(&clockless_manual);
  let setup =
    ActorSystemSetup::empty().with_setup(SchedulerSetup::new(move || Arc::clone(&installed) as Arc<dyn Scheduler>));
  let mut clockless = ActorSystem::with_setup(
    "InjectedClocklessReceiveTimeout",
    Arc::new(ClocklessBoundary(ChannelBoundary::new())),
    setup,
  );
  let clockless_timeouts = Arc::new(Mutex::new(Vec::new()));
  let recorded = Arc::clone(&clockless_timeouts);
  let _actor = clockless.actor_of(Props::new(move || TimeoutRecorder {
    initial: ReceiveTimeoutSetting::Finite(delay),
    timeouts: Arc::clone(&recorded),
  }));
  clockless.run_until_idle();
  clockless_manual.time_passes(delay);
  clockless.run_until_idle();
  assert_eq!(*clockless_timeouts.lock().unwrap(), vec![(delay, true)]);
  clockless.terminate_and_run();
}

#[derive(Clone, Copy)]
struct ArmStateTimeout;
#[derive(Clone, Copy)]
struct ArmNamed;
#[derive(Clone, Copy)]
struct CancelNamed;
#[derive(Clone, Copy)]
struct NamedFire;

fn build_fsm(state_timeouts: Arc<AtomicUsize>, named_fires: Arc<AtomicUsize>) -> Fsm<u8, ()> {
  let mut fsm = Fsm::new();
  fsm.start_with(0, ());
  fsm.when(0, move |_: &mut ActorContext<'_>, view: &FsmView<u8>, message: &Message, _: &()| {
    if message.is::<ArmStateTimeout>() {
      Some(FsmState::stay().for_max(FsmTimeout::After(Duration::from_millis(50))))
    } else if message.is::<ArmNamed>() {
      view.start_timer_with_fixed_delay("repeat", Message::new(NamedFire), Duration::from_millis(30));
      Some(FsmState::stay())
    } else if message.is::<CancelNamed>() {
      view.cancel_timer("repeat");
      Some(FsmState::stay())
    } else if message.is::<NamedFire>() {
      named_fires.fetch_add(1, Ordering::SeqCst);
      Some(FsmState::stay())
    } else if message.is::<StateTimeout>() {
      state_timeouts.fetch_add(1, Ordering::SeqCst);
      Some(FsmState::stay())
    } else {
      None
    }
  });
  fsm
}

#[test]
fn fsm_state_and_named_timers_fire_only_on_manual_time_passes() {
  let (mut system, manual, clock) = manual_system("InjectedFsmTimers");
  let (state_timeouts, named_fires) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
  let (st, nf) = (Arc::clone(&state_timeouts), Arc::clone(&named_fires));
  let fsm = system.actor_of(Props::new(move || build_fsm(Arc::clone(&st), Arc::clone(&nf))));
  let step = |sys: &mut ActorSystem, ms: u64| {
    manual.time_passes(Duration::from_millis(ms));
    sys.run_until_idle();
  };

  fsm.tell(ArmStateTimeout, fsm.no_sender());
  system.run_until_idle();
  clock.advance(Duration::from_secs(10));
  system.run_until_idle();
  assert_eq!(state_timeouts.load(Ordering::SeqCst), 0);
  step(&mut system, 49);
  assert_eq!(state_timeouts.load(Ordering::SeqCst), 0);
  step(&mut system, 1);
  assert_eq!(state_timeouts.load(Ordering::SeqCst), 1);

  fsm.tell(ArmNamed, fsm.no_sender());
  system.run_until_idle();
  clock.advance(Duration::from_secs(10));
  system.run_until_idle();
  assert_eq!(named_fires.load(Ordering::SeqCst), 0);
  step(&mut system, 30);
  assert_eq!(named_fires.load(Ordering::SeqCst), 1);
  step(&mut system, 30);
  assert_eq!(named_fires.load(Ordering::SeqCst), 2);
  fsm.tell(CancelNamed, fsm.no_sender());
  system.run_until_idle();
  step(&mut system, 120);
  assert_eq!(named_fires.load(Ordering::SeqCst), 2);
  system.terminate_and_run();
}

struct SilentActor;
impl Actor for SilentActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

#[test]
fn scatter_gather_timeout_fires_only_on_manual_time_passes() {
  let (mut system, manual, clock) = manual_system("InjectedScatterGatherTimeout");
  let routee = system.actor_of(Props::new(|| SilentActor));
  let pool = system.actor_of(
    Props::empty()
      .with_router(RouterConfig::new(PoolKind::ScatterGatherFirstCompleted { within: Duration::from_millis(50) }, 0)),
  );
  let replies: Arc<Mutex<Vec<Message>>> = Arc::new(Mutex::new(Vec::new()));
  let recorded = Arc::clone(&replies);
  let asker: ActorRef = system.function_ref("asker", move |_, message| recorded.lock().unwrap().push(message));
  pool.tell(AddRoutee::new(Routee::ActorRef(routee)), asker.clone());
  system.run_until_idle();
  pool.tell("work", asker);
  system.run_until_idle();

  clock.advance(Duration::from_secs(10));
  system.run_until_idle();
  assert!(replies.lock().unwrap().is_empty());
  manual.time_passes(Duration::from_millis(49));
  system.run_until_idle();
  assert!(replies.lock().unwrap().is_empty());
  manual.time_passes(Duration::from_millis(1));
  system.run_until_idle();
  let received = replies.lock().unwrap();
  assert_eq!(received.len(), 1);
  assert!(received[0].downcast_ref::<Status>().and_then(Status::cause).is_some_and(|c| c.is::<AskTimeoutException>()));

  system.terminate_and_run();
}
