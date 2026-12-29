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

//! Verifies receive timeouts, FSM timers, and scatter-gather deadlines run
//! through the `Scheduler` installed via `SchedulerSetup` (#575).

use core::time::Duration;
use std::sync::{
  atomic::{AtomicUsize, Ordering},
  Arc, Mutex,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::fsm::Fsm;
use fraktor_actor_kernel::kernel::actor::fsm::FsmState;
use fraktor_actor_kernel::kernel::actor::fsm::FsmTimeout;
use fraktor_actor_kernel::kernel::actor::fsm::FsmView;
use fraktor_actor_kernel::kernel::actor::fsm::StateTimeout;
use fraktor_actor_kernel::kernel::actor::receive_timeout::NotInfluenceReceiveTimeout;
use fraktor_actor_kernel::kernel::actor::receive_timeout::ReceiveTimeout;
use fraktor_actor_kernel::kernel::actor::receive_timeout::ReceiveTimeoutSetting;
use fraktor_actor_kernel::kernel::actor::scheduler::Scheduler;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup, SchedulerSetup};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::actor::Status;
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::{Envelope, Message};
use fraktor_actor_kernel::kernel::routing::router_config::PoolKind;
use fraktor_actor_kernel::kernel::routing::router_config::RouterConfig;
use fraktor_actor_kernel::kernel::routing::{management::AddRoutee, AskTimeoutError, Routee};
use fraktor_actor_port::Clock;
use fraktor_testkit::manual_scheduler::ManualScheduler;

#[derive(Default)]
struct ControlledClock(Mutex<Duration>);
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
  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.0.poll_within(max)
  }
  fn has_pending(&self) -> bool {
    self.0.has_pending()
  }
  fn close(&self) {
    self.0.close();
  }
}

fn manual_setup(manual: &Arc<ManualScheduler>) -> ActorSystemSetup {
  let installed = Arc::clone(manual);
  ActorSystemSetup::empty().with_setup(SchedulerSetup::new(move |_, _, _| Arc::clone(&installed) as Arc<dyn Scheduler>))
}

fn send<M: Send + Sync + 'static>(system: &mut ActorSystem, target: &ActorRef, msg: M) {
  target.tell(msg, target.no_sender());
  system.run_until_idle();
}

fn step(system: &mut ActorSystem, manual: &ManualScheduler, ms: u64) {
  manual.time_passes(Duration::from_millis(ms));
  system.run_until_idle();
}

fn jump_clock(system: &mut ActorSystem, clock: &ControlledClock) {
  *clock.0.lock().unwrap() += Duration::from_secs(10);
  system.run_until_idle();
}

#[derive(Clone, Copy)]
struct TransparentTick;
impl NotInfluenceReceiveTimeout for TransparentTick {}
#[derive(Clone, Copy)]
enum Cmd {
  Set(ReceiveTimeoutSetting),
  Tick,
  Stop,
  ArmState,
  ArmNamed,
  CancelNamed,
  NamedFire,
}

struct TimeoutRecorder(ReceiveTimeoutSetting, Arc<Mutex<Vec<(Duration, bool)>>>);
impl Actor for TimeoutRecorder {
  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    ctx.set_receive_timeout(self.0);
    Ok(())
  }
  fn receive(&mut self, ctx: &mut ActorContext<'_>, msg: Message) -> Result<(), ActorError> {
    if let Some(t) = msg.downcast_ref::<ReceiveTimeout>() {
      self.1.lock().unwrap().push((t.timeout(), ctx.sender() == ctx.dead_letters()));
    } else if let Some(&Cmd::Set(s)) = msg.downcast_ref::<Cmd>() {
      ctx.set_receive_timeout(s);
    } else if matches!(msg.downcast_ref::<Cmd>(), Some(Cmd::Stop)) {
      let me = ctx.self_ref();
      ctx.stop(&me);
    }
    Ok(())
  }
}

struct SilentActor;
impl Actor for SilentActor {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

#[test]
fn injected_manual_scheduler_drives_receive_timeout_fsm_and_scatter_gather() {
  let manual = Arc::new(ManualScheduler::new());
  let clock = Arc::new(ControlledClock::default());
  let mut system = ActorSystem::with_setup(
    "InjectedSchedulerTimers",
    Arc::new(ChannelBoundary::new()),
    manual_setup(&manual).with_setup(ClockSetup::new(Arc::clone(&clock) as Arc<dyn Clock>)),
  );
  system.register_not_influence_receive_timeout::<TransparentTick>();
  let delay = Duration::from_millis(50);
  // 1. Receive timeout: ignores system clock, fires on time_passes, respects reschedule/cancel/stop.
  let timeouts = Arc::new(Mutex::new(Vec::new()));
  let rec = Arc::clone(&timeouts);
  let actor = system.actor_of(Props::new(move || TimeoutRecorder(ReceiveTimeoutSetting::Finite(delay), rec.clone())));
  system.run_until_idle();
  jump_clock(&mut system, &clock);
  step(&mut system, &manual, 49);
  assert!(timeouts.lock().unwrap().is_empty());
  step(&mut system, &manual, 1);
  assert_eq!(*timeouts.lock().unwrap(), vec![(delay, true)]);
  step(&mut system, &manual, 30);
  send(&mut system, &actor, Cmd::Tick);
  step(&mut system, &manual, 30);
  assert_eq!(timeouts.lock().unwrap().len(), 1);
  send(&mut system, &actor, TransparentTick);
  step(&mut system, &manual, 20);
  assert_eq!(timeouts.lock().unwrap().len(), 2);
  send(&mut system, &actor, Cmd::Set(ReceiveTimeoutSetting::Undefined));
  step(&mut system, &manual, 100);
  send(&mut system, &actor, Cmd::Set(ReceiveTimeoutSetting::Finite(delay)));
  send(&mut system, &actor, Cmd::Stop);
  step(&mut system, &manual, 100);
  assert_eq!(timeouts.lock().unwrap().len(), 2);
  // 2. FSM state timeout and repeating named timer.
  let (st, nf) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
  let (st2, nf2) = (Arc::clone(&st), Arc::clone(&nf));
  let fsm = system.actor_of(Props::with_context(move |context| {
    let mut f = Fsm::new(context);
    f.start_with(0u8, ());
    let (st, nf) = (Arc::clone(&st2), Arc::clone(&nf2));
    f.when(0, move |_: &mut ActorContext<'_>, view: &FsmView<u8>, msg: &Message, _: &()| {
      if msg.is::<StateTimeout>() {
        st.fetch_add(1, Ordering::SeqCst);
        return Ok(Some(FsmState::stay()));
      }
      let Some(received) = msg.downcast_ref::<Cmd>() else {
        return Ok(None);
      };
      match received {
        | Cmd::ArmState => return Ok(Some(FsmState::stay().for_max(FsmTimeout::After(delay)))),
        | Cmd::ArmNamed => {
          view.start_timer_with_fixed_delay("repeat", Message::new(Cmd::NamedFire), Duration::from_millis(30))?
        },
        | Cmd::CancelNamed => view.cancel_timer("repeat"),
        | Cmd::NamedFire => {
          nf.fetch_add(1, Ordering::SeqCst);
        },
        | _ => return Ok(None),
      }
      Ok(Some(FsmState::stay()))
    });
    f
  }));
  send(&mut system, &fsm, Cmd::ArmState);
  jump_clock(&mut system, &clock);
  step(&mut system, &manual, 49);
  assert_eq!(st.load(Ordering::SeqCst), 0);
  step(&mut system, &manual, 1);
  assert_eq!(st.load(Ordering::SeqCst), 1);
  send(&mut system, &fsm, Cmd::ArmNamed);
  jump_clock(&mut system, &clock);
  assert_eq!(nf.load(Ordering::SeqCst), 0);
  step(&mut system, &manual, 30);
  step(&mut system, &manual, 30);
  assert_eq!(nf.load(Ordering::SeqCst), 2);
  send(&mut system, &fsm, Cmd::CancelNamed);
  step(&mut system, &manual, 120);
  assert_eq!(nf.load(Ordering::SeqCst), 2);
  // 3. Scatter-gather timeout.
  let routee = system.actor_of(Props::new(|| SilentActor));
  let pool = system.actor_of(
    Props::empty().with_router(RouterConfig::new(PoolKind::ScatterGatherFirstCompleted { within: delay }, 0)),
  );
  let replies: Arc<Mutex<Vec<Message>>> = Arc::new(Mutex::new(Vec::new()));
  let r = Arc::clone(&replies);
  let asker: ActorRef = system.function_ref("asker", move |_, msg| r.lock().unwrap().push(msg));
  pool.tell(AddRoutee::new(Routee::ActorRef(routee)), asker.clone());
  system.run_until_idle();
  pool.tell("work", asker);
  system.run_until_idle();
  jump_clock(&mut system, &clock);
  step(&mut system, &manual, 49);
  assert!(replies.lock().unwrap().is_empty());
  step(&mut system, &manual, 1);
  assert!(replies.lock().unwrap()[0]
    .downcast_ref::<Status>()
    .and_then(Status::cause)
    .is_some_and(|c| c.is::<AskTimeoutError>()));
  system.terminate_and_run();

  // 4. Clockless boundary with injected ManualScheduler.
  let cm = Arc::new(ManualScheduler::new());
  let mut clockless = ActorSystem::with_setup(
    "InjectedClockless",
    Arc::new(ClocklessBoundary(ChannelBoundary::new())),
    manual_setup(&cm),
  );
  let ct = Arc::new(Mutex::new(Vec::new()));
  let rec = Arc::clone(&ct);
  let _a = clockless.actor_of(Props::new(move || TimeoutRecorder(ReceiveTimeoutSetting::Finite(delay), rec.clone())));
  clockless.run_until_idle();
  step(&mut clockless, &cm, 50);
  assert_eq!(*ct.lock().unwrap(), vec![(delay, true)]);
  clockless.terminate_and_run();
}
