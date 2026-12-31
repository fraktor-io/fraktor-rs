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

// #688: an actor calls back into its own system from `receive` on the same
// thread, as Pekko allows (`ActorCell.scala:568-585` puts no limit on it).
// Another thread that drives the system meanwhile is still refused early
// until stage 5 (#256).

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::future::Future;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::condvar::CondvarSignalFactory;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::{termination::TerminationFuture, ActorSystem, WeakActorSystem};
use fraktor_actor_kernel::kernel::actor::dispatch_settings::DispatchSettings;
use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;
use fraktor_actor_kernel::kernel::actor::logging::{Debug, LogEvent};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::SupervisorStrategy;
use fraktor_actor_kernel::kernel::actor::system_guardian::RegisterTerminationHook;
use fraktor_actor_kernel::kernel::actor::system_guardian::TerminationHook;
use fraktor_actor_kernel::kernel::actor::system_guardian::TerminationHookDone;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::dispatch::{DispatcherPrerequisites, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::event::{EventClass, EventStream};
use fraktor_actor_kernel::kernel::message::Message;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use std::any::Any;
use std::thread;
const HANG_LIMIT: Duration = Duration::from_secs(10);

type Log = Arc<Mutex<Vec<String>>>;

fn record(log: &Log, entry: impl Into<String>) {
  log.lock().unwrap().push(entry.into());
}

fn entries(log: &Log) -> Vec<String> {
  log.lock().unwrap().clone()
}

fn panic_text(payload: Box<dyn Any + Send>) -> String {
  payload
    .downcast_ref::<&str>()
    .map(|text| (*text).to_string())
    .or_else(|| payload.downcast_ref::<String>().cloned())
    .unwrap_or_default()
}

struct Recorder {
  name: &'static str,
  log: Log,
}

impl Actor for Recorder {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let text = message.downcast_ref::<&str>().copied().unwrap_or("other");
    record(&self.log, format!("{} got {text}", self.name));
    Ok(())
  }
}

fn recorder(name: &'static str, log: &Log) -> Props {
  let log = log.clone();
  Props::new(move || Recorder { name, log: log.clone() })
}

/// Runs `body` once, on the first message it receives.
struct OnReceive<F>(Option<F>);

impl<F> Actor for OnReceive<F>
where
  F: FnOnce(&mut ActorContext<'_>) + Send + 'static,
{
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    if let Some(body) = self.0.take() {
      body(context);
    };
    Ok(())
  }
}

fn on_receive<F>(body: F) -> Props
where
  F: FnOnce(&mut ActorContext<'_>) + Clone + Send + Sync + 'static,
{
  Props::new(move || OnReceive(Some(body.clone())))
}

#[derive(Default)]
struct WakeCount(Mutex<usize>);

impl Wake for WakeCount {
  fn wake(self: Arc<Self>) {
    *self.0.lock().unwrap() += 1;
  }
}

#[test]
fn run_one_from_receive_delivers_to_another_actor_before_the_receive_returns() {
  let mut system = ActorSystem::new("ReentryRunOne", Arc::new(ChannelBoundary::new()));
  let log: Log = Log::default();
  let inner = system.actor_of(recorder("inner", &log));
  let outer_log = log.clone();
  let outer = system.actor_of(on_receive(move |context: &mut ActorContext<'_>| {
    inner.tell("go", context.self_ref());
    let delivered = context.system().run_one();
    record(&outer_log, format!("outer resumed after run_one {delivered}"));
  }));
  system.run_until_idle();
  outer.tell("go", system.dead_letters());
  system.run_until_idle();
  assert_eq!(entries(&log), ["inner got go", "outer resumed after run_one true"]);
}

#[test]
fn spawn_and_stop_from_receive_take_effect_before_the_receive_returns() {
  let mut system = ActorSystem::new("ReentrySpawnStop", Arc::new(ChannelBoundary::new()));
  let log: Log = Log::default();
  let sibling = system.actor_of(recorder("sibling", &log));
  let outer_log = log.clone();
  let outer = system.actor_of(on_receive(move |context: &mut ActorContext<'_>| {
    let system = context.system();
    let parent = context.self_ref();
    let strategy = SupervisorStrategy::default_strategy();
    let first = system.try_spawn_child(&parent, Props::empty(), Some("kid"), strategy.clone());
    let second = system.try_spawn_child(&parent, Props::empty(), Some("kid"), strategy);
    record(
      &outer_log,
      format!("spawn {} then {}", first.is_ok(), matches!(second, Err(ActorCreationError::InvalidName(_)))),
    );
    system.watch(&parent, &sibling);
    sibling.tell("before stop", parent);
    system.stop(&sibling);
    system.run_until_idle();
    record(&outer_log, format!("sibling stopped {}", system.is_actor_terminated(&sibling)));
  }));
  system.run_until_idle();
  outer.tell("go", system.dead_letters());
  system.run_until_idle();
  assert_eq!(entries(&log), ["spawn true then true", "sibling got before stop", "sibling stopped true"]);
}

#[test]
fn another_thread_runs_concurrently_while_a_receive_drives_the_system() {
  let mut system = ActorSystem::new("ReentryOtherThread", Arc::new(ChannelBoundary::new()));
  let log: Log = Log::default();
  let outer_log = log.clone();
  let outer = system.actor_of(on_receive(move |context: &mut ActorContext<'_>| {
    let system = context.system();
    let refused = thread::scope(|scope| {
      scope.spawn(|| catch_unwind(AssertUnwindSafe(|| system.run_one())).err().map(panic_text)).join().unwrap()
    });
    record(&outer_log, refused.unwrap_or_else(|| "accepted".to_string()));
  }));
  system.run_until_idle();
  outer.tell("go", system.dead_letters());
  system.run_until_idle();
  assert_eq!(entries(&log), ["accepted"]);
}

/// #1224: Without a system-wide execution permit, another thread calling into
/// a system with `DispatcherPrerequisites` runs immediately without waiting
/// for an unrelated actor's `receive` to return.
#[test]
fn another_thread_does_not_wait_for_an_unrelated_receive_on_a_system_with_prerequisites() {
  let mut dispatch_settings = DispatchSettings::new();
  dispatch_settings.alias_dispatcher(INTERNAL_DISPATCHER_ID, DEFAULT_DISPATCHER_ID);
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatch_settings);
  let mut system = ActorSystem::with_setup("ReentryOtherThreadConcurrent", Arc::new(ChannelBoundary::new()), setup);
  let log: Log = Log::default();
  let outer_log = log.clone();
  let outer = system.actor_of(on_receive(move |context: &mut ActorContext<'_>| {
    let system = context.system();
    let (done_tx, done_rx) = mpsc::channel();
    let caller = thread::spawn(move || {
      let outcome = catch_unwind(AssertUnwindSafe(|| system.run_one())).err().map(panic_text);
      drop(done_tx.send(outcome));
    });
    let outcome = done_rx
      .recv_timeout(TestTimeFactor::from_env().dilated(HANG_LIMIT))
      .expect("concurrent call must not block on unrelated receive");
    caller.join().unwrap();
    record(&outer_log, outcome.unwrap_or_else(|| "completed concurrently".to_string()));
  }));
  system.run_until_idle();
  outer.tell("go", system.dead_letters());
  system.run_until_idle();
  assert_eq!(entries(&log), ["completed concurrently"]);
}

/// A thread that is not driving the system asks the guardian to stop a
/// top-level actor, as Pekko's `ActorSystem.stop` tells it `StopChild`; the
/// request is not refused, and the actor stops when the system runs (#1191).
#[test]
fn another_thread_asks_the_guardian_to_stop_while_a_receive_drives_the_system() {
  let mut system = ActorSystem::new("ReentryStopThroughGuardian", Arc::new(ChannelBoundary::new()));
  let log: Log = Log::default();
  let target = system.actor_of(recorder("target", &log));
  let requested = target.clone();
  let outer_log = log.clone();
  let outer = system.actor_of(on_receive(move |context: &mut ActorContext<'_>| {
    let system = context.system();
    let sent = thread::scope(|scope| {
      scope.spawn(|| catch_unwind(AssertUnwindSafe(|| system.stop_through_guardian(&requested)))).join().unwrap()
    });
    record(&outer_log, format!("sent {}", sent.map_or_else(panic_text, |sent| sent.to_string())));
  }));
  system.run_until_idle();
  outer.tell("go", system.dead_letters());
  system.run_until_idle();
  assert_eq!(entries(&log), ["sent true"]);
  assert!(system.is_actor_terminated(&target), "the guardian stopped the actor");
}

/// Only a child of `/user` or `/system` is stopped through its guardian;
/// nothing is sent for any other target.
#[test]
fn a_target_outside_the_guardians_is_not_stopped_through_a_guardian() {
  let system = ActorSystem::new("StopThroughGuardianOutside", Arc::new(ChannelBoundary::new()));
  assert!(!system.downgrade().stop_through_guardian(&system.dead_letters()));
}

#[test]
fn reentry_through_another_system_reaches_the_first_system_again() {
  let mut first = ActorSystem::new("ReentryFirst", Arc::new(ChannelBoundary::new()));
  let mut second = ActorSystem::new("ReentrySecond", Arc::new(ChannelBoundary::new()));
  let log: Log = Log::default();
  let target = first.actor_of(recorder("target", &log));
  let first_weak = first.downgrade();
  let middle_log = log.clone();
  let middle = second.actor_of(on_receive(move |context: &mut ActorContext<'_>| {
    target.tell("from second", context.self_ref());
    let delivered = first_weak.run_one();
    record(&middle_log, format!("second resumed after run_one {delivered}"));
  }));
  second.run_until_idle();
  let second_weak = second.downgrade();
  let outer_log = log.clone();
  let outer = first.actor_of(on_receive(move |context: &mut ActorContext<'_>| {
    middle.tell("go", context.self_ref());
    second_weak.run_until_idle();
    record(&outer_log, "first resumed");
  }));
  first.run_until_idle();
  outer.tell("go", first.dead_letters());
  first.run_until_idle();
  assert_eq!(entries(&log), ["target got from second", "second resumed after run_one true", "first resumed"]);
}

#[test]
fn the_system_is_free_again_after_a_nested_call_unwinds() {
  let mut system = ActorSystem::without_failure_catcher("ReentryUnwind", Arc::new(ChannelBoundary::new()));
  let weak = system.downgrade();
  let failing = system.actor_of(on_receive(|_: &mut ActorContext<'_>| panic!("inner failed")));
  let outer = system.actor_of(on_receive(move |context: &mut ActorContext<'_>| {
    failing.tell("fail", context.self_ref());
    context.system().run_one();
  }));
  system.run_until_idle();
  outer.tell("go", system.dead_letters());
  let unwound = catch_unwind(AssertUnwindSafe(|| system.run_until_idle())).err().map(panic_text);
  assert_eq!(unwound.as_deref(), Some("inner failed"));
  let from_another_thread = thread::spawn({
    let weak = weak.clone();
    move || catch_unwind(AssertUnwindSafe(|| weak.run_until_idle())).err().map(panic_text)
  })
  .join()
  .unwrap();
  assert_eq!(from_another_thread, None, "the unwind must give the permit back");
  assert!(catch_unwind(AssertUnwindSafe(|| weak.run_until_idle())).is_ok());
}

#[test]
fn termination_started_from_receive_completes_once_after_the_receive_returns() {
  let mut system = ActorSystem::new("ReentryTermination", Arc::new(ChannelBoundary::new()));
  let log: Log = Log::default();
  let future = system.when_terminated();
  let wakes = Arc::new(WakeCount::default());
  let waker = Waker::from(wakes.clone());
  let mut polled = future.clone();
  assert!(matches!(std::pin::Pin::new(&mut polled).poll(&mut Context::from_waker(&waker)), Poll::Pending));
  let callback_log = log.clone();
  let callback_future = future.clone();
  system
    .register_on_termination(move || {
      record(&callback_log, format!("callback with future completed {}", callback_future.is_completed()));
    })
    .unwrap();
  let outer_log = log.clone();
  let outer_future = future.clone();
  let outer_wakes = wakes.clone();
  let outer = system.actor_of(on_receive(move |context: &mut ActorContext<'_>| {
    let system = context.system();
    let user_guardian = system.resolve_actor_ref(&context.self_ref().path().parent());
    system.stop(&user_guardian);
    system.run_until_idle();
    record(
      &outer_log,
      format!(
        "receive returns with future completed {} after {} wakes",
        outer_future.is_completed(),
        outer_wakes.0.lock().unwrap()
      ),
    );
  }));
  system.run_until_idle();
  outer.tell("go", system.dead_letters());
  system.run_until_idle();
  assert_eq!(
    entries(&log),
    ["receive returns with future completed false after 0 wakes", "callback with future completed false"]
  );
  assert!(future.is_completed());
  assert_eq!(*wakes.0.lock().unwrap(), 1);
}

/// A termination hook that answers only when released, and then drives the
/// system from the same `receive`.
struct ReleasedHook {
  system_guardian: ActorRef,
  future: TerminationFuture,
  log: Log,
}

impl Actor for ReleasedHook {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.tell(&self.system_guardian, RegisterTerminationHook);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<TerminationHook>() {
      record(&self.log, "hook asked");
    } else if message == "release" {
      context.tell(&self.system_guardian, TerminationHookDone);
      context.system().run_until_idle();
      record(&self.log, format!("hook resumes with future completed {}", self.future.is_completed()));
    };
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    record(&self.log, "hook stopped");
    Ok(())
  }
}

#[test]
fn the_last_hook_answering_from_receive_ends_the_system_after_the_receive_returns() {
  let mut system = ActorSystem::new("ReentryHook", Arc::new(ChannelBoundary::new()));
  let log: Log = Log::default();
  let future = system.when_terminated();
  let root = system.dead_letters().path().parent();
  let system_guardian = system.resolve_actor_ref(&root.with_child("system"));
  let hook_log = log.clone();
  let hook_future = future.clone();
  let hook = system
    .system_actor_of(
      Props::new(move || ReleasedHook {
        system_guardian: system_guardian.clone(),
        future: hook_future.clone(),
        log: hook_log.clone(),
      }),
      "hook",
    )
    .unwrap();
  system.run_until_idle();
  system.terminate();
  system.run_until_idle();
  assert!(!future.is_completed(), "the system waits for the hook");
  hook.tell("release", system.dead_letters());
  system.run_until_idle();
  assert_eq!(entries(&log), ["hook asked", "hook resumes with future completed false", "hook stopped"]);
  assert!(future.is_completed());
}

/// A termination hook that answers when released, drives the system from
/// the same `receive`, and then fails.
struct FailingReleasedHook {
  system_guardian: ActorRef,
}

impl Actor for FailingReleasedHook {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.tell(&self.system_guardian, RegisterTerminationHook);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message == "release" {
      context.tell(&self.system_guardian, TerminationHookDone);
      context.system().run_until_idle();
      panic!("hook failed after answering");
    };
    Ok(())
  }
}

// The receive that answered the last hook unwinds after its nested run.
// The same drive publishes the end of the system once (#636, #737).
#[test]
fn the_end_is_published_once_after_the_last_hook_unwinds_from_receive() {
  let mut system = ActorSystem::without_failure_catcher("ReentryHookUnwind", Arc::new(ChannelBoundary::new()));
  let future = system.when_terminated();
  let wakes = Arc::new(WakeCount::default());
  let waker = Waker::from(wakes.clone());
  let mut polled = future.clone();
  assert!(matches!(std::pin::Pin::new(&mut polled).poll(&mut Context::from_waker(&waker)), Poll::Pending));
  let root = system.dead_letters().path().parent();
  let system_guardian = system.resolve_actor_ref(&root.with_child("system"));
  let hook = system
    .system_actor_of(Props::new(move || FailingReleasedHook { system_guardian: system_guardian.clone() }), "hook")
    .unwrap();
  system.run_until_idle();
  system.terminate();
  system.run_until_idle();
  hook.tell("release", system.dead_letters());
  let unwound = catch_unwind(AssertUnwindSafe(|| system.run_until_idle())).err().map(panic_text);
  assert_eq!(unwound.as_deref(), Some("hook failed after answering"));
  // Fatal unwind calls `terminate` and propagates the panic; driving the system
  // completes the end once (ActorSystem.scala:875-924).
  system.run_until_idle();
  assert!(future.is_completed());
  assert_eq!(*wakes.0.lock().unwrap(), 1);
  system.run_until_idle();
  assert_eq!(*wakes.0.lock().unwrap(), 1);
}

#[test]
fn post_stop_registers_a_termination_callback_while_the_system_ends() {
  let mut system = ActorSystem::new("ReentryPostStop", Arc::new(ChannelBoundary::new()));
  let log: Log = Log::default();
  struct Registers {
    system: WeakActorSystem,
    log: Log,
  }
  impl Actor for Registers {
    fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      Ok(())
    }

    fn post_stop(&mut self) -> Result<(), ActorError> {
      let log = self.log.clone();
      let accepted = self.system.register_on_termination(move || record(&log, "late callback ran"));
      record(&self.log, format!("post_stop registration ok {}", accepted.is_ok()));
      Ok(())
    }
  }
  let weak = system.downgrade();
  let actor_log = log.clone();
  system.actor_of(Props::new(move || Registers { system: weak.clone(), log: actor_log.clone() }));
  system.run_until_idle();
  let future = system.terminate();
  system.run_until_idle();
  assert_eq!(entries(&log), ["post_stop registration ok true", "late callback ran"]);
  assert!(future.is_completed());
}

#[test]
fn a_termination_callback_may_stop_another_function_reference() {
  let (done, finished) = mpsc::channel();
  thread::spawn(move || {
    let mut system = ActorSystem::new("ReentryCallback", Arc::new(ChannelBoundary::new()));
    let log: Log = Log::default();
    let first = system.function_ref("first", |_: Option<&ActorRef>, _: Message| {});
    let second = system.function_ref("second", |_: Option<&ActorRef>, _: Message| {});
    let weak = system.downgrade();
    let callback_log = log.clone();
    let (first_seen, second_target) = (first.clone(), second);
    system.downgrade().on_termination(move |stopped: &ActorRef| {
      if stopped == &first_seen {
        record(&callback_log, "first ended");
        weak.stop(&second_target);
      } else if stopped == &second_target {
        record(&callback_log, "second ended");
      }
    });
    system.stop(&first);
    system.run_until_idle();
    done.send(entries(&log)).unwrap();
  });
  let observed = finished
    .recv_timeout(TestTimeFactor::from_env().dilated(HANG_LIMIT))
    .expect("a callback that stops another reference must return");
  assert_eq!(observed, ["first ended", "second ended"]);
}

#[derive(Clone, Copy, Debug)]
struct Notice;

#[test]
fn the_unsubscriber_debug_events_of_a_stop_from_receive_are_published_once_before_the_receive_returns() {
  let mut system = ActorSystem::new("ReentryUnsubscriber", Arc::new(ChannelBoundary::new()));
  let log: Log = Log::default();
  let stream = EventStream::new(system.downgrade(), true);
  stream.start_unsubscriber();
  let debug_log = log.clone();
  let listener = system.function_ref("debugs", move |_: Option<&ActorRef>, message: Message| {
    if let Some(debug) = message.downcast_ref::<Debug>() {
      record(&debug_log, debug.message().expect("the event carries a message").to_string());
    }
  });
  assert!(stream.subscribe(Some(listener), EventClass::of::<Debug>()));
  let subscriber = system.actor_of(recorder("subscriber", &log));
  assert!(stream.subscribe(Some(subscriber.clone()), EventClass::of::<Notice>()));
  system.run_until_idle();
  let rendered = subscriber.to_string();
  log.lock().unwrap().clear();
  let outer_log = log.clone();
  let outer = system.actor_of(on_receive(move |context: &mut ActorContext<'_>| {
    let system = context.system();
    system.stop(&subscriber);
    system.run_until_idle();
    record(&outer_log, "outer resumed");
  }));
  system.run_until_idle();
  outer.tell("go", system.dead_letters());
  system.run_until_idle();
  let observed: Vec<String> =
    entries(&log).into_iter().filter(|entry| entry.contains(&rendered) || entry == "outer resumed").collect();
  assert_eq!(
    observed,
    [
      format!("unsubscribe {rendered} from EventStream, because it was terminated"),
      format!("unsubscribing {rendered} from all channels"),
      format!("unwatching {rendered}, since has no subscriptions"),
      "outer resumed".to_string(),
    ]
  );
}

/// What a termination callback observed when it stopped another function
/// reference, ended the system, and drove it, all before returning.
struct EndFromCallback {
  log: Log,
  future: TerminationFuture,
  wakes: Arc<WakeCount>,
}

/// Stops `first`, whose termination callback stops `second`, stops `/user`
/// while an ordinary top-level actor is still running, and calls
/// `run_until_idle`. The callback runs outside every actor's run, so only
/// the callback itself stands between the nested run and the end of the
/// system (#707).
fn end_the_system_from_a_termination_callback() -> EndFromCallback {
  let (done, finished) = mpsc::channel();
  thread::spawn(move || {
    let mut system = ActorSystem::new("ReentryCallbackEnd", Arc::new(ChannelBoundary::new()));
    let log: Log = Log::default();
    let worker = system.actor_of(recorder("worker", &log));
    system.run_until_idle();
    let first = system.function_ref("first", |_: Option<&ActorRef>, _: Message| {});
    let second = system.function_ref("second", |_: Option<&ActorRef>, _: Message| {});
    let future = system.when_terminated();
    let wakes = Arc::new(WakeCount::default());
    let waker = Waker::from(wakes.clone());
    let mut polled = future.clone();
    assert!(matches!(std::pin::Pin::new(&mut polled).poll(&mut Context::from_waker(&waker)), Poll::Pending));
    let weak = system.downgrade();
    let user_guardian = weak.resolve_actor_ref(&worker.path().parent());
    let callback_log = log.clone();
    let (first_seen, second_seen) = (first.clone(), second);
    let (callback_future, callback_wakes) = (future.clone(), wakes.clone());
    system.downgrade().on_termination(move |stopped: &ActorRef| {
      if stopped == &first_seen {
        weak.stop(&second_seen);
        weak.stop(&user_guardian);
        weak.run_until_idle();
        record(
          &callback_log,
          format!(
            "first returns with future completed {} after {} wakes",
            callback_future.is_completed(),
            callback_wakes.0.lock().unwrap()
          ),
        );
      } else if stopped == &second_seen {
        record(&callback_log, format!("second ended with future completed {}", callback_future.is_completed()));
      }
    });
    system.stop(&first);
    system.run_until_idle();
    done.send(EndFromCallback { log, future, wakes }).unwrap();
  });
  finished
    .recv_timeout(TestTimeFactor::from_env().dilated(HANG_LIMIT))
    .expect("a callback that ends the system must return")
}

// #707: the end of the system must not drop the notice of `second`, which
// the running callback queued by stopping it. The callback contract runs
// every registered callback for every stopped reference, once.
#[test]
fn ending_the_system_from_a_termination_callback_keeps_the_notices_it_queued() {
  let observed = end_the_system_from_a_termination_callback();
  let seconds = entries(&observed.log).into_iter().filter(|entry| entry.starts_with("second ended")).count();
  assert_eq!(seconds, 1, "the queued notice of second must run once: {:?}", entries(&observed.log));
}

// #707 / #2446: `WeakActorSystem::on_termination` callbacks do not block
// system completion when the callback itself drives the system to completion
// (`ActorSystem.scala:1335-1364`), while still keeping queued stop notices
// alive for delivery.
#[test]
fn an_end_started_from_a_termination_callback_completes_after_the_callback_returns() {
  let observed = end_the_system_from_a_termination_callback();
  assert_eq!(
    entries(&observed.log),
    ["first returns with future completed true after 1 wakes", "second ended with future completed true"]
  );
  assert!(observed.future.is_completed());
  assert_eq!(*observed.wakes.0.lock().unwrap(), 1);
}

/// Calls `terminate` on the system it shares with the test from its
/// `receive`, and records what it sees.
struct TerminatesFromReceive {
  system: Arc<Mutex<Option<ActorSystem>>>,
  log: Log,
}

impl Actor for TerminatesFromReceive {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let future = self.system.lock().unwrap().as_mut().expect("the shared system").terminate();
    record(&self.log, format!("receive returns, terminated {}", future.is_completed()));
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    record(&self.log, "post_stop");
    Ok(())
  }
}

// #708: Pekko's `terminate()` only starts the end (`ActorSystem.scala:1120-1148`,
// `finalTerminate` stops the user guardian), so the `receive` that called it
// goes on, the actor's `postStop` runs after it returns, and `whenTerminated`
// completes once, after that.
#[test]
fn terminate_from_receive_runs_the_callers_post_stop_before_the_end() {
  let shared: Arc<Mutex<Option<ActorSystem>>> =
    Arc::new(Mutex::new(Some(ActorSystem::new("ReentryTerminateFromReceive", Arc::new(ChannelBoundary::new())))));
  let log: Log = Log::default();
  let (weak, future, dead_letters, actor) = {
    let mut guard = shared.lock().unwrap();
    let system = guard.as_mut().expect("the shared system");
    let props = Props::new({
      let shared = Arc::clone(&shared);
      let log = log.clone();
      move || TerminatesFromReceive { system: Arc::clone(&shared), log: log.clone() }
    });
    let actor = system.actor_of(props);
    (system.downgrade(), system.when_terminated(), system.dead_letters(), actor)
  };
  let wakes = Arc::new(WakeCount::default());
  let waker = Waker::from(wakes.clone());
  let mut polled = future.clone();
  weak.run_until_idle();
  assert!(matches!(std::pin::Pin::new(&mut polled).poll(&mut Context::from_waker(&waker)), Poll::Pending));

  actor.tell("terminate", dead_letters);
  weak.run_until_idle();

  assert_eq!(entries(&log), ["receive returns, terminated false", "post_stop"]);
  assert!(future.is_completed());
  assert_eq!(*wakes.0.lock().unwrap(), 1);
  let system = shared.lock().unwrap().take();
  drop(system);
}

/// Where a termination callback calls `terminate` among its other calls into
/// the system.
#[derive(Clone, Copy)]
enum TerminateInCallback {
  /// Stops `second`, then calls `terminate`.
  AfterStoppingSecond,
  /// Calls `terminate`, then stops `second` and drives the system.
  BeforeStoppingSecond,
}

/// Stops `first` from outside every run. Its termination callback calls
/// `terminate` on the system it shares with the test and stops `second`, in
/// the given order. The callback runs outside every actor's run, so only the
/// callback itself stands between `terminate` and the end of the system
/// (#836).
fn terminate_the_system_from_a_termination_callback(order: TerminateInCallback) -> EndFromCallback {
  let (done, finished) = mpsc::channel();
  thread::spawn(move || {
    let shared: Arc<Mutex<Option<ActorSystem>>> =
      Arc::new(Mutex::new(Some(ActorSystem::new("ReentryCallbackTerminate", Arc::new(ChannelBoundary::new())))));
    let log: Log = Log::default();
    let (weak, first, second, future) = {
      let mut guard = shared.lock().unwrap();
      let system = guard.as_mut().expect("the shared system");
      system.actor_of(recorder("worker", &log));
      let first = system.function_ref("first", |_: Option<&ActorRef>, _: Message| {});
      let second = system.function_ref("second", |_: Option<&ActorRef>, _: Message| {});
      (system.downgrade(), first, second, system.when_terminated())
    };
    weak.run_until_idle();
    let wakes = Arc::new(WakeCount::default());
    let waker = Waker::from(wakes.clone());
    let mut polled = future.clone();
    assert!(matches!(std::pin::Pin::new(&mut polled).poll(&mut Context::from_waker(&waker)), Poll::Pending));
    let callback_log = log.clone();
    let (callback_shared, callback_weak) = (Arc::clone(&shared), weak.clone());
    let (first_seen, second_seen) = (first.clone(), second);
    let (callback_future, callback_wakes) = (future.clone(), wakes.clone());
    weak.on_termination(move |stopped: &ActorRef| {
      let terminate = || {
        callback_shared.lock().unwrap().as_mut().expect("the shared system").terminate();
      };
      if stopped == &first_seen {
        match order {
          | TerminateInCallback::AfterStoppingSecond => {
            callback_weak.stop(&second_seen);
            terminate();
          },
          | TerminateInCallback::BeforeStoppingSecond => {
            terminate();
            callback_weak.stop(&second_seen);
            callback_weak.run_until_idle();
          },
        }
        record(
          &callback_log,
          format!(
            "first returns with future completed {} after {} wakes",
            callback_future.is_completed(),
            callback_wakes.0.lock().unwrap()
          ),
        );
      } else if stopped == &second_seen {
        record(&callback_log, format!("second ended with future completed {}", callback_future.is_completed()));
      }
    });
    weak.stop(&first);
    weak.run_until_idle();
    let system = shared.lock().unwrap().take();
    drop(system);
    done.send(EndFromCallback { log, future, wakes }).unwrap();
  });
  finished
    .recv_timeout(TestTimeFactor::from_env().dilated(HANG_LIMIT))
    .expect("a callback that terminates the system must return")
}

// #836: Pekko's `terminate()` only starts the end (`ActorSystem.scala:1120-1148`),
// and `whenTerminated` completes after the termination callbacks have run
// (`:1031-1033`, `:1335-1363`). A `terminate` called from a running
// termination callback, outside every actor's run, must leave the future
// pending with no wake until the callback returns, keep the notice of
// `second` the callback queued, and complete once afterwards.
#[test]
fn terminate_from_a_termination_callback_completes_after_the_callback_returns() {
  let observed = terminate_the_system_from_a_termination_callback(TerminateInCallback::AfterStoppingSecond);
  assert_eq!(
    entries(&observed.log),
    ["first returns with future completed false after 0 wakes", "second ended with future completed false"]
  );
  assert!(observed.future.is_completed());
  assert_eq!(*observed.wakes.0.lock().unwrap(), 1);
}

// #836 / #2446: the same, when the callback goes on calling into the system
// after `terminate` and drives it: the system completes and the queued notice
// of `second` still runs once.
#[test]
fn terminate_from_a_termination_callback_lets_the_callback_go_on_calling_the_system() {
  let observed = terminate_the_system_from_a_termination_callback(TerminateInCallback::BeforeStoppingSecond);
  assert_eq!(
    entries(&observed.log),
    ["first returns with future completed true after 1 wakes", "second ended with future completed true"]
  );
  assert!(observed.future.is_completed());
  assert_eq!(*observed.wakes.0.lock().unwrap(), 1);
}
