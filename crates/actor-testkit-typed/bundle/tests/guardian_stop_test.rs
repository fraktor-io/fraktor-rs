// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! How a typed system ends when its guardian ends by itself (#2722).
//!
//! `GuardianStopInterceptor` (`GuardianStartupBehavior.scala:57-90`) runs the
//! coordinated shutdown when a message or a signal leaves the guardian with a
//! behavior that is not alive. Upstream has one case for it, a guardian that
//! stops on a message (`ActorSystemSpec.scala:74-89`, ported in
//! `actor_system_spec.rs`).

use std::{
  any::Any,
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc, Arc, Mutex,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::coordinated_shutdown::{ActorSystemTerminateReason, CoordinatedShutdownId},
    dispatch_settings::DispatchSettings,
    logging::{EventSink, LogEvent, LogLevel},
    setup::ActorSystemSetup,
    supervision::ActorError,
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
};
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors, Signal, SupervisorStrategy},
};
use fraktor_testkit_typed::{TestError, TestKitSettings};

use crate::support::{executors, setup};

/// What happened to a system and to its guardian, in order.
#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<String>>>);

impl Log {
  fn note(&self, entry: impl Into<String>) {
    self.0.lock().unwrap().push(entry.into());
  }

  fn count(&self, entry: &str) -> usize {
    self.0.lock().unwrap().iter().filter(|noted| *noted == entry).count()
  }
}

impl EventSink for Log {
  fn publish(&self, event: &dyn LogEvent) {
    if event.level() == LogLevel::Error {
      self.note(event.message().unwrap_or_default());
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

/// Starts a system with `guardian`, sends it `message`, and drives it until it
/// has ended normally.
fn ends_with<T: Send + 'static>(name: &str, log: &Log, guardian: Behavior<T>, message: T) -> ActorSystem<T> {
  let system = ActorSystem::new(guardian, name, Arc::new(ChannelBoundary::new()));
  system.classic().set_event_sink(Arc::new(log.clone()));
  system.tell(message);
  let limit = Instant::now() + TestKitSettings::new().dilated(Duration::from_secs(3));
  while !system.when_terminated().is_completed() && Instant::now() < limit {
    system.classic().downgrade().run_until_idle();
    thread::yield_now();
  }
  assert!(system.when_terminated().is_completed(), "the system ends normally: {:?}", log.0);
  system
}

/// Asserts that the coordinated shutdown of `system` ran, for the reason a
/// `terminate()` gives.
fn assert_shut_down<T: Send + 'static>(system: &ActorSystem<T>) {
  let shutdown = system.classic().extension(&CoordinatedShutdownId).expect("the coordinated shutdown has run");
  let reason: Arc<dyn Any> = shutdown.shutdown_reason().expect("the coordinated shutdown has a reason");
  assert!(reason.is::<ActorSystemTerminateReason>(), "the system was terminated");
}

fn assert_not_shut_down<T: Send + 'static>(system: &ActorSystem<T>) {
  // The first dead letter can create the extension without starting a run
  // (DeadLetterListener.scala:47-50, CoordinatedShutdown.scala:678-682).
  match system.classic().extension(&CoordinatedShutdownId) {
    | Ok(shutdown) => {
      let reason = shutdown.shutdown_reason();
      assert!(reason.is_none(), "unexpected coordinated shutdown with reason {reason:?}");
    },
    | Err(error) => assert_eq!(error.cause_name(), "ExtensionNotRegistered"),
  }
}

const FAILURE: &str = "the guardian fails";

fn fails<T: Send + 'static>(log: &Log) -> Behavior<T> {
  let log = log.clone();
  Behaviors::try_receive_with_signal(
    |_, _| Err(ActorError::from(TestError::new(FAILURE))),
    move |_, signal| {
      if matches!(signal, Signal::PostStop) {
        log.note("post_stop");
      }
      Ok(Behaviors::same())
    },
  )
}

#[test]
fn a_guardian_that_stops_on_a_signal_shuts_the_system_down() {
  let log = Log::default();
  let ended = log.clone();
  let guardian = Behaviors::setup(move |ctx| {
    let child = ctx.spawn_anonymous(Behaviors::receive_message::<u32, _>(|_| Behaviors::stopped()));
    ctx.watch(&child);
    let ended = ended.clone();
    Behaviors::receive_with_signal(
      move |_, n: u32| {
        child.tell(n);
        Behaviors::same()
      },
      move |_, signal| match signal {
        | Signal::Terminated(_) => Behaviors::stopped(),
        | Signal::PostStop => {
          ended.note("post_stop");
          Behaviors::same()
        },
        | _ => Behaviors::unhandled(),
      },
    )
  });

  let system = ends_with("StopsOnASignal", &log, guardian, 1);

  assert_shut_down(&system);
  assert_eq!(log.count("post_stop"), 1);
}

/// A supervisor whose strategy is to stop answers a failure with a failed
/// behavior (`Supervision.scala:162-171`). The guardian then stops by itself:
/// its adapter does not rethrow the failure (`ActorSystem.scala:318-319`,
/// `ActorAdapter.scala:172-176`), so `/` sees none and reports none.
#[test]
fn a_guardian_that_its_supervisor_stops_shuts_the_system_down() {
  let log = Log::default();
  let guardian = Behaviors::supervise(fails::<u32>(&log)).on_failure_any(SupervisorStrategy::stop());

  let system = ends_with("StoppedByItsSupervisor", &log, guardian, 1);

  assert_shut_down(&system);
  assert_eq!(log.count("post_stop"), 1);
  assert_eq!(log.count(FAILURE), 0, "{:?}", log.0);
}

/// Pekko's interceptor takes `Any`, so it also sees a message that passes by a
/// transformation, because it is of the inner type already.
#[test]
fn a_guardian_that_stops_on_a_message_of_its_inner_type_shuts_the_system_down() {
  let log = Log::default();
  let ended = log.clone();
  let inner = Behaviors::receive_with_signal(
    |ctx, text: String| {
      if text == "stop" {
        return Behaviors::stopped();
      }
      ctx.self_ref().tell(String::from("stop"));
      Behaviors::same()
    },
    move |_, signal| {
      if matches!(signal, Signal::PostStop) {
        ended.note("post_stop");
      }
      Behaviors::same()
    },
  );
  let guardian = inner.transform_messages(|n: u32| Some(n.to_string()));

  let system = ends_with("StopsOnAnInnerMessage", &log, guardian, 1);

  assert_shut_down(&system);
  assert_eq!(log.count("post_stop"), 1);
}

/// The timer of a supervisor starts the guardian again, and the behavior that
/// starts has stopped.
#[test]
fn a_guardian_that_stops_as_its_supervisor_restarts_it_shuts_the_system_down() {
  let log = Log::default();
  let starts = Arc::new(AtomicUsize::new(0));
  let failing = log.clone();
  let started = Behaviors::setup(move |_| match starts.fetch_add(1, Ordering::Relaxed) {
    | 0 => fails::<u32>(&failing),
    | _ => Behaviors::stopped(),
  });
  let backoff = Duration::from_millis(1);
  let strategy = SupervisorStrategy::restart_with_backoff(backoff, backoff, 0.0);

  let system = ends_with("StopsInItsRestart", &log, Behaviors::supervise(started).on_failure_any(strategy), 1);

  assert_shut_down(&system);
  assert_eq!(log.count(FAILURE), 0, "{:?}", log.0);
}

struct OneThreadFactory(Arc<dyn DispatcherExecutorFactory>);

impl DispatcherExecutorFactory for OneThreadFactory {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.0.create_pinned(name)
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.0.create_pinned(name)
  }
}

/// The guardian tells an actor below `/system` its last words and stops in the
/// same message. `/system` runs on `pekko.actor.internal-dispatcher`
/// (`ActorRefProvider.scala:599`) and takes the end of `/user` as a message
/// (`ActorRefProvider.scala:346`), behind the run of that actor when one thread
/// runs both the default and internal dispatchers.
#[test]
fn an_actor_of_system_hears_the_last_words_of_a_guardian_that_stops() {
  let one = Arc::new(OneThreadFactory(executors()));
  let mut internal_is_default = DispatchSettings::new();
  internal_is_default.alias_dispatcher(INTERNAL_DISPATCHER_ID, DEFAULT_DISPATCHER_ID);
  let one_thread = setup(Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, one, Throughput::new(5)))
    .with_setup(internal_is_default);
  let ways = [("by hand", ActorSystemSetup::empty()), ("on one thread", one_thread)];
  let limit = TestKitSettings::new().dilated(Duration::from_secs(10));
  for (how, setup) in ways {
    let guardian = Behaviors::receive_message(|listener: ActorRef<&str>| {
      listener.tell("last words");
      Behaviors::stopped()
    });
    let mut system = ActorSystem::with_setup(guardian, "LastWords", Arc::new(ChannelBoundary::new()), setup);
    let (ready, started) = mpsc::channel();
    let (hears, heard) = mpsc::channel();
    let listener = Behaviors::setup(move |_| {
      ready.send(()).expect("the test holds the other end");
      let hears = hears.clone();
      Behaviors::receive_message(move |words| {
        hears.send(words).expect("the test holds the other end");
        Behaviors::same()
      })
    });
    let listener = system.system_actor_of(listener, "listener").expect("a free name below /system");
    system.run_until_idle();
    started.recv_timeout(limit).unwrap_or_else(|_| panic!("the listener starts {how}"));

    system.tell(listener);
    system.run_until_idle();

    assert!(system.when_terminated().try_await_result(limit).is_ok(), "the system ends {how}");
    assert_eq!(heard.try_iter().collect::<Vec<_>>(), ["last words"], "{how}");
  }
}

/// The interceptor leaves an exception alone. `/` stops the guardian that
/// failed, and no coordinated shutdown runs.
#[test]
fn a_guardian_that_fails_ends_the_system_without_a_shutdown() {
  let log = Log::default();

  let system = ends_with("Fails", &log, fails::<u32>(&log), 1);

  assert_not_shut_down(&system);
  assert_eq!(log.count(FAILURE), 1, "{:?}", log.0);
  assert_eq!(log.count("post_stop"), 1);
}

/// `GuardianStopInterceptor` does not override `aroundStart`.
#[test]
fn a_guardian_that_stops_while_it_starts_ends_the_system_without_a_shutdown() {
  let log = Log::default();

  let system = ends_with("StopsInItsStart", &log, Behaviors::setup::<u32, _>(|_| Behaviors::stopped()), 1);

  assert_not_shut_down(&system);
}
