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

//! Regression tests for #2633: classic timers and backoff supervisors must
//! schedule sends on the actor's own dispatcher rather than the system's
//! default dispatcher.
//!
//! Apache Pekko v2.0.0 references:
//! - `actor/src/main/scala/org/apache/pekko/actor/dungeon/TimerSchedulerImpl.scala:94-100`
//! - `actor/src/main/scala/org/apache/pekko/pattern/internal/BackoffOnStopSupervisor.scala:55,86`
//! - `actor/src/main/scala/org/apache/pekko/pattern/internal/BackoffOnRestartSupervisor.scala:52,71,95`
//! - `actor/src/main/scala/org/apache/pekko/pattern/HandleBackoff.scala:34,47`

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::Arc;
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ForkJoinExecutorFactory;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::{
  ActorError, Directive, RestartLimit, RestartWindow, SupervisorStrategy,
};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::backoff::{BackoffOpts, BackoffSupervisor};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const WORKER_DISPATCHER: &str = "worker-dispatcher";
const LIMIT: Duration = Duration::from_secs(3);

fn dilated(time: Duration) -> Duration {
  TestTimeFactor::from_env().dilated(time)
}

fn one_thread() -> ForkJoinExecutorFactory {
  ForkJoinExecutorFactory::new(NonZeroUsize::new(1).expect("one thread"))
}

fn system_with_two_dispatchers(name: &str) -> ActorSystem {
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(one_thread()), Throughput::new(5))
    .with_executor(WORKER_DISPATCHER, Arc::new(one_thread()), Throughput::new(5));
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup)
}

fn block_default_dispatcher(system: &ActorSystem) -> Sender<()> {
  let (entered_tx, entered_rx) = mpsc::channel();
  let (release_tx, release_rx) = mpsc::channel::<()>();
  system
    .execution_context()
    .execute(Box::new(move || {
      match entered_tx.send(()) {
        | Ok(()) | Err(_) => {},
      }
      match release_rx.recv() {
        | Ok(()) | Err(_) => {},
      }
    }))
    .expect("the executor takes the task");
  entered_rx.recv_timeout(dilated(LIMIT)).expect("default dispatcher thread must be occupied");
  release_tx
}

struct TimerActor {
  fired: Sender<()>,
}

struct StartTimer;
struct TimerFired;

impl Actor for TimerActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<StartTimer>() {
      context.timers().start_single_timer("k", Message::new(TimerFired), Duration::from_millis(20))?;
    } else if message.is::<TimerFired>() {
      match self.fired.send(()) {
        | Ok(()) | Err(_) => {},
      }
    }
    Ok(())
  }
}

#[test]
fn classic_timers_deliver_on_actor_dispatcher_when_default_is_blocked() {
  let mut system = system_with_two_dispatchers("classic-timers-blocked-default");
  let (tx, rx) = mpsc::channel();
  let actor = system
    .actor_of_named(
      Props::new(move || TimerActor { fired: tx.clone() }).with_dispatcher(WORKER_DISPATCHER),
      "timer-actor",
    )
    .expect("spawn timer actor");
  let release = block_default_dispatcher(&system);
  actor.tell(StartTimer, system.dead_letters());

  let outcome = rx.recv_timeout(dilated(LIMIT));
  release.send(()).expect("the task holds the thread until this");
  system.terminate();
  assert!(outcome.is_ok(), "classic timer must fire on actor dispatcher even when default dispatcher is blocked");
}

struct StoppingChild {
  starts: Arc<AtomicUsize>,
  restarted: Sender<usize>,
}

struct StopNow;
struct FailNow;

impl Actor for StoppingChild {
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let n = self.starts.fetch_add(1, Ordering::AcqRel) + 1;
    match self.restarted.send(n) {
      | Ok(()) | Err(_) => {},
    }
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<StopNow>() {
      let self_ref = context.self_ref();
      context.stop(&self_ref);
    } else if message.is::<FailNow>() {
      return Err(ActorError::message("boom"));
    }
    Ok(())
  }
}

fn recv_nth(rx: &Receiver<usize>, target: usize) -> bool {
  let deadline = Instant::now() + dilated(LIMIT);
  while let Some(rem) = deadline.checked_duration_since(Instant::now()) {
    match rx.recv_timeout(rem) {
      | Ok(n) if n >= target => return true,
      | Ok(_) => {},
      | Err(_) => return false,
    }
  }
  false
}

#[test]
fn backoff_on_stop_restarts_on_actor_dispatcher_when_default_is_blocked() {
  let mut system = system_with_two_dispatchers("backoff-stop-blocked-default");
  let starts = Arc::new(AtomicUsize::new(0));
  let (tx, rx) = mpsc::channel();
  let child_props = {
    let starts = Arc::clone(&starts);
    Props::new(move || StoppingChild { starts: Arc::clone(&starts), restarted: tx.clone() })
      .with_dispatcher(WORKER_DISPATCHER)
  };
  let opts = BackoffOpts::on_stop(child_props, "child", Duration::from_millis(20), Duration::from_millis(50), 0.0);
  let supervisor = system
    .actor_of_named(BackoffSupervisor::props(opts).unwrap().with_dispatcher(WORKER_DISPATCHER), "backoff-stop")
    .expect("spawn backoff-on-stop supervisor");

  assert!(recv_nth(&rx, 1), "initial child must start");
  let release = block_default_dispatcher(&system);
  supervisor.tell(StopNow, system.dead_letters());
  let restarted = recv_nth(&rx, 2);
  release.send(()).expect("the task holds the thread until this");
  system.terminate();
  assert!(restarted, "backoff-on-stop must restart child even when default dispatcher is blocked");
}

#[test]
fn backoff_on_restart_schedules_on_actor_dispatcher_when_default_is_blocked() {
  let mut system = system_with_two_dispatchers("backoff-restart-blocked-default");
  let starts = Arc::new(AtomicUsize::new(0));
  let (tx, rx) = mpsc::channel();
  let child_props = {
    let starts = Arc::clone(&starts);
    Props::new(move || StoppingChild { starts: Arc::clone(&starts), restarted: tx.clone() })
      .with_dispatcher(WORKER_DISPATCHER)
  };
  let strategy = SupervisorStrategy::one_for_one_with_window(
    RestartLimit::new(3),
    RestartWindow::Within(Duration::from_millis(200)),
  )
  .with_decider(|_, _| Directive::Restart);
  let opts = BackoffOpts::on_failure(child_props, "child", Duration::from_millis(20), Duration::from_millis(50), 0.0)
    .with_supervisor_strategy(strategy);
  let supervisor = system
    .actor_of_named(BackoffSupervisor::props(opts).unwrap().with_dispatcher(WORKER_DISPATCHER), "backoff-restart")
    .expect("spawn backoff-on-restart supervisor");

  assert!(recv_nth(&rx, 1), "initial child must start");
  let release = block_default_dispatcher(&system);
  supervisor.tell(FailNow, system.dead_letters());
  let restarted = recv_nth(&rx, 2);
  release.send(()).expect("the task holds the thread until this");
  system.terminate();
  assert!(restarted, "backoff-on-restart must restart child even when default dispatcher is blocked");
}
