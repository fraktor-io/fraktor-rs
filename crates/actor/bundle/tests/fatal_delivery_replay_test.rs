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

//! Replays `fatal_delivery_contract.qnt` on a real `ActorSystem`.

// #393: replays `../kernel/specs/interface/fatal_delivery_contract.qnt` traces (written by
// scripts/fatal_delivery_traces.py) against a system whose failure catcher
// lets an actor's panic through. With `jvm-exit-on-fatal-error` on, the
// uncaught handler exits the process (`ActorSystem.scala:891-893`); with it
// off, it terminates the system (`ActorSystem.scala:894-896`), so the actor's
// `postStop` and the termination callback run once and `whenTerminated`
// completes before the failure reaches the caller.
//
// A real boundary's hook ends the process. The hook here records the state
// at the exit and returns, and the replay compares that state with the
// spec's state after the exit, since nothing runs after it in Pekko.

use core::time::Duration;
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::{
  configuration::FatalErrorSettings, termination::TerminationFuture, ActorSystem, WeakActorSystem,
};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::SupervisorStrategy;
use fraktor_actor_kernel::kernel::actor::{
  system_guardian::{RegisterTerminationHook, TerminationHook, TerminationHookDone},
  Actor, ActorContext, PoisonPill, Props,
};
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::{Envelope, Message};
use fraktor_actor_port::supervision::{FailureCatcher, RunOutcome};
use serde::Deserialize;

use core::mem;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const FATAL: &str = "a fatal failure";

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Step {
  input: String,
  phase: String,
  exits: u32,
  post_stops: u32,
  callbacks: u32,
  completed: bool,
  delivered: u32,
  failure_returned: bool,
}

#[derive(Debug)]
struct Divergence {
  step: usize,
  actual: Step,
  expected: Step,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  exit_on_test: Vec<Step>,
  exit_off_test: Vec<Step>,
}

fn traces() -> Traces {
  itf::from_str(include_str!("fatal_delivery_traces.json")).expect("decode the fatal delivery traces")
}

/// What the replay counts on the Rust side.
#[derive(Default)]
struct Counts {
  post_stops: AtomicU32,
  callbacks: AtomicU32,
  delivered: AtomicU32,
}

/// The counts and the end of the system, as one observation.
#[derive(Clone, Copy)]
struct Seen {
  post_stops: u32,
  callbacks: u32,
  completed: bool,
  delivered: u32,
}

impl Counts {
  fn seen(&self, future: Option<&TerminationFuture>) -> Seen {
    Seen {
      post_stops: self.post_stops.load(Ordering::SeqCst),
      callbacks: self.callbacks.load(Ordering::SeqCst),
      completed: future.is_some_and(TerminationFuture::is_completed),
      delivered: self.delivered.load(Ordering::SeqCst),
    }
  }
}

struct PassThroughCatcher;

impl FailureCatcher for PassThroughCatcher {
  fn run(&self, body: &mut dyn FnMut()) -> RunOutcome {
    body();
    RunOutcome::Completed
  }
}

/// A standard boundary whose fatal error hook records the state at the exit.
struct ExitRecordingBoundary {
  transport: ChannelBoundary,
  counts: Arc<Counts>,
  future: Mutex<Option<TerminationFuture>>,
  exits: Mutex<Vec<Seen>>,
}

impl ExitRecordingBoundary {
  fn exits(&self) -> Vec<Seen> {
    self.exits.lock().unwrap().clone()
  }
}

impl ShardBoundary for ExitRecordingBoundary {
  fn monotonic_time(&self) -> Option<Duration> {
    self.transport.monotonic_time()
  }

  fn exit_on_fatal_error(&self) {
    let future = self.future.lock().unwrap().clone();
    let seen = self.counts.seen(future.as_ref());
    self.exits.lock().unwrap().push(seen);
  }

  fn post(&self, envelope: Envelope) {
    self.transport.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.transport.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.transport.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.transport.has_pending()
  }

  fn close(&self) {
    self.transport.close();
  }
}

/// Handles `work`, and fails fatally on `fatal`.
struct Worker {
  counts: Arc<Counts>,
}

impl Actor for Worker {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"fatal") {
      panic::panic_any(FATAL);
    }
    self.counts.delivered.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.counts.post_stops.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

fn observe(input: &str, boundary: &ExitRecordingBoundary, future: &TerminationFuture, failure_returned: bool) -> Step {
  let exits = boundary.exits();
  let (phase, seen) = match exits.first() {
    | Some(at_exit) => ("exited", *at_exit),
    | None if future.is_completed() => ("terminated", boundary.counts.seen(Some(future))),
    | None => ("running", boundary.counts.seen(Some(future))),
  };
  Step {
    input: input.to_string(),
    phase: phase.to_string(),
    exits: u32::try_from(exits.len()).expect("a small count"),
    post_stops: seen.post_stops,
    callbacks: seen.callbacks,
    completed: seen.completed,
    delivered: seen.delivered,
    failure_returned,
  }
}

fn system_with_probe(name: &str, exit_on: bool) -> (ActorSystem, Arc<ExitRecordingBoundary>, TerminationFuture) {
  let counts = Arc::new(Counts::default());
  let boundary = Arc::new(ExitRecordingBoundary {
    transport: ChannelBoundary::new(),
    counts: Arc::clone(&counts),
    future: Mutex::new(None),
    exits: Mutex::new(Vec::new()),
  });
  let setup = ActorSystemSetup::empty().with_setup(FatalErrorSettings::new(exit_on));
  let system = ActorSystem::with_setup_and_failure_catcher(name, boundary.clone(), setup, Arc::new(PassThroughCatcher));
  system
    .register_on_termination(move || {
      counts.callbacks.fetch_add(1, Ordering::SeqCst);
    })
    .expect("a running system accepts a termination callback");
  let future = system.when_terminated();
  *boundary.future.lock().unwrap() = Some(future.clone());
  (system, boundary, future)
}

fn replay(steps: Vec<Step>, exit_on: bool, expected_inputs: &[&str]) -> Result<(), Box<Divergence>> {
  let inputs: Vec<_> = steps.iter().map(|step| step.input.as_str()).collect();
  assert_eq!(inputs.as_slice(), expected_inputs);

  let (mut system, boundary, future) = system_with_probe("FatalDelivery", exit_on);
  let worker = system.actor_of(worker_props(&boundary));
  system.run_until_idle();

  let mut failure_returned = false;
  for (index, step) in steps.into_iter().enumerate() {
    let input = step.input.clone();
    match input.as_str() {
      | "ready" => {},
      | "tell" | "late" => {
        worker.tell("work", system.dead_letters());
        system.run_until_idle();
      },
      | "fatal" => {
        worker.tell("fatal", system.dead_letters());
        failure_returned = panic::catch_unwind(AssertUnwindSafe(|| system.run_until_idle())).is_err();
        if !exit_on {
          system.run_until_idle();
        }
      },
      | other => panic!("unknown fatal delivery input {other}"),
    }
    let actual = observe(&input, &boundary, &future, failure_returned);
    if actual != step {
      return Err(Box::new(Divergence { step: index, actual, expected: step }));
    }
  }
  Ok(())
}

#[test]
fn fatal_delivery_replay_exit_on() {
  replay(traces().exit_on_test, true, &["ready", "tell", "fatal"])
    .unwrap_or_else(|divergence| panic!("{divergence:?}"));
}

#[test]
fn fatal_delivery_replay_exit_off() {
  replay(traces().exit_off_test, false, &["ready", "tell", "fatal", "late"])
    .unwrap_or_else(|divergence| panic!("{divergence:?}"));
}

#[test]
fn fatal_delivery_replay_rejects_broken_exit_policy() {
  // A system with exit off follows the exit-on run up to the fatal failure and then stays in the
  // state the exit-off run of the spec reaches at the same step.
  let Traces { exit_on_test, exit_off_test } = traces();
  assert_eq!(exit_on_test[..2], exit_off_test[..2], "both runs agree before the fatal failure");
  let exit_off_at_fatal = exit_off_test[2].clone();
  let exit_on_at_fatal = exit_on_test[2].clone();
  let divergence =
    replay(exit_on_test, false, &["ready", "tell", "fatal"]).expect_err("exit off follows the exit-on run");
  assert_eq!(divergence.step, 2);
  assert_eq!(divergence.actual, exit_off_at_fatal, "the exit-off run of the spec");
  assert_eq!(divergence.expected, exit_on_at_fatal, "the exit-on run of the spec");
}

#[derive(Clone, Copy, Debug, Deserialize)]
enum Drive {
  ReusedPermit,
  OtherSystem,
  DuringTerminate,
  Reserved,
  WaitingForHook,
}

enum ShutdownDrive {
  DuringTerminate,
  Reserved,
  WaitingForHook,
}

#[derive(Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Observation {
  panic_returned: bool,
  exits: u32,
  callbacks: u32,
  completed: bool,
  nested_exits: u32,
  nested_completed: bool,
}

impl Observation {
  fn system_state(mut self, boundary: &ExitRecordingBoundary, future: &TerminationFuture) -> Self {
    self.exits = boundary.exits.lock().unwrap().len().try_into().unwrap();
    self.callbacks = boundary.counts.callbacks.load(Ordering::SeqCst);
    self.completed = future.is_completed();
    self
  }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ContextTrace {
  context: Drive,
  exit_on: bool,
  fixed: [Observation; 2],
  legacy: [Observation; 2],
}

fn worker_props(boundary: &ExitRecordingBoundary) -> Props {
  let counts = Arc::clone(&boundary.counts);
  Props::new(move || Worker { counts: Arc::clone(&counts) })
}

fn returned_fatal<R>(drive: impl FnOnce() -> R) -> bool {
  panic::catch_unwind(AssertUnwindSafe(drive)).is_err_and(|payload| payload.downcast_ref::<&str>() == Some(&FATAL))
}

#[derive(Clone)]
struct NestedDriver {
  worker: ActorRef,
  target: WeakActorSystem,
  drive_nested: bool,
  boundary: Arc<ExitRecordingBoundary>,
  future: TerminationFuture,
  caught: Arc<Mutex<Observation>>,
}

impl Actor for NestedDriver {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.worker.tell("fatal", context.self_ref());
    let panic_returned = returned_fatal(|| self.target.run_one());
    if self.drive_nested {
      self.target.run_until_idle();
    }
    *self.caught.lock().unwrap() = Observation {
      panic_returned,
      nested_exits: self.boundary.exits.lock().unwrap().len().try_into().unwrap(),
      nested_completed: self.future.is_completed(),
      ..Observation::default()
    };
    Ok(())
  }
}

fn drive_from_receive(system: &mut ActorSystem, driver: NestedDriver) -> Observation {
  let caught = Arc::clone(&driver.caught);
  let actor = system.actor_of(Props::new(move || driver.clone()));
  system.run_until_idle();
  actor.tell((), system.dead_letters());
  system.run_until_idle();
  let mut observed = caught.lock().unwrap();
  mem::take(&mut *observed)
}

fn spawn_system_actor(system: &ActorSystem, name: &str, props: Props) -> ActorRef {
  let guardian = system.dead_letters().path().parent().with_child("system");
  let guardian = system.resolve_actor_ref(&guardian);
  system
    .downgrade()
    .try_spawn_child(&guardian, props, Some(name), SupervisorStrategy::default_strategy())
    .expect("a live system guardian starts a child")
}

struct FailOnUserStop(ActorRef, ActorRef);

impl Actor for FailOnUserStop {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.0.tell("fatal", self.1.clone());
    Ok(())
  }
}

struct WaitingHook {
  guardian: ActorRef,
  received: Arc<AtomicU32>,
}

impl Actor for WaitingHook {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.tell(&self.guardian, RegisterTerminationHook);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<TerminationHook>() {
      self.received.fetch_add(1, Ordering::SeqCst);
    } else {
      context.tell(&self.guardian, TerminationHookDone);
    };
    Ok(())
  }
}

fn drive_with_hook_wait(system: &mut ActorSystem, worker: &ActorRef) -> bool {
  let guardian = system.resolve_actor_ref(&system.dead_letters().path().parent().with_child("system"));
  let received = Arc::new(AtomicU32::new(0));
  let hook_received = Arc::clone(&received);
  let hook = spawn_system_actor(
    system,
    "hook",
    Props::new(move || WaitingHook { guardian: guardian.clone(), received: Arc::clone(&hook_received) }),
  );
  system.run_until_idle();
  let future = system.terminate_and_run();
  assert_eq!(received.load(Ordering::SeqCst), 1);
  assert!(!future.is_completed());

  worker.tell("fatal", system.dead_letters());
  hook.tell("release", system.dead_letters());
  returned_fatal(|| system.run_until_idle())
}

fn drive_during_shutdown(
  system: &mut ActorSystem,
  boundary: &ExitRecordingBoundary,
  drive: &ShutdownDrive,
) -> Observation {
  let worker = spawn_system_actor(system, "worker", worker_props(boundary));
  let panic_returned = match drive {
    | ShutdownDrive::DuringTerminate => {
      system.actor_of(worker_props(boundary));
      system.run_until_idle();
      worker.tell("fatal", system.dead_letters());
      let returned = returned_fatal(|| system.terminate_and_run());
      system.run_until_idle();
      returned
    },
    | ShutdownDrive::Reserved => {
      let sender = system.dead_letters();
      system.actor_of(Props::new(move || FailOnUserStop(worker.clone(), sender.clone())));
      system.run_until_idle();
      let user = system.dead_letters().path().parent().with_child("user");
      system.actor_selection(&user).tell(PoisonPill, system.dead_letters());
      let returned = returned_fatal(|| system.run_until_idle());
      system.run_until_idle();
      returned
    },
    | ShutdownDrive::WaitingForHook => {
      let returned = drive_with_hook_wait(system, &worker);
      system.run_until_idle();
      returned
    },
  };
  Observation { panic_returned, ..Observation::default() }
}

fn drive_context(system: &mut ActorSystem, boundary: &Arc<ExitRecordingBoundary>, drive: Drive) -> Observation {
  match drive {
    | Drive::ReusedPermit | Drive::OtherSystem => {
      let driver = NestedDriver {
        worker: system.actor_of(worker_props(boundary)),
        target: system.downgrade(),
        drive_nested: matches!(drive, Drive::OtherSystem),
        boundary: Arc::clone(boundary),
        future: system.when_terminated(),
        caught: Arc::new(Mutex::new(Observation::default())),
      };
      if matches!(drive, Drive::ReusedPermit) {
        drive_from_receive(system, driver)
      } else {
        system.run_until_idle();
        let mut other = ActorSystem::new("OuterSystem", Arc::new(ChannelBoundary::new()));
        let observed = drive_from_receive(&mut other, driver);
        assert!(!other.is_terminated());
        observed
      }
    },
    | Drive::DuringTerminate => drive_during_shutdown(system, boundary, &ShutdownDrive::DuringTerminate),
    | Drive::Reserved => drive_during_shutdown(system, boundary, &ShutdownDrive::Reserved),
    | Drive::WaitingForHook => drive_during_shutdown(system, boundary, &ShutdownDrive::WaitingForHook),
  }
}

#[test]
fn fatal_delivery_contexts_match_quint_traces() {
  let traces: Vec<ContextTrace> = itf::from_str(include_str!("fatal_delivery_contexts_traces.json"))
    .expect("decode the fatal delivery context traces");
  for trace in traces {
    let (mut system, boundary, future) = system_with_probe("FatalDeliveryContext", trace.exit_on);
    assert_eq!(Observation::default().system_state(&boundary, &future), trace.fixed[0]);
    let observed = drive_context(&mut system, &boundary, trace.context).system_state(&boundary, &future);
    assert_eq!(observed, trace.fixed[1], "{:?}, exit on = {}", trace.context, trace.exit_on);
    system.terminate_and_run();
    assert_eq!(boundary.counts.callbacks.load(Ordering::SeqCst), 1);
    assert!(future.is_completed());
  }
}

#[test]
fn fatal_delivery_contexts_reject_the_legacy_quint_traces() {
  let traces: Vec<ContextTrace> = itf::from_str(include_str!("fatal_delivery_contexts_traces.json"))
    .expect("decode the fatal delivery context traces");
  for trace in traces {
    let (mut system, boundary, future) = system_with_probe("FatalDeliveryContext", trace.exit_on);
    assert_eq!(Observation::default().system_state(&boundary, &future), trace.fixed[0]);
    assert_eq!(trace.fixed[0], trace.legacy[0]);
    let observed = drive_context(&mut system, &boundary, trace.context).system_state(&boundary, &future);
    assert_ne!(observed, trace.legacy[1], "{:?}, exit on = {}", trace.context, trace.exit_on);
    assert_eq!(observed, trace.fixed[1], "{:?}, exit on = {}", trace.context, trace.exit_on);
    system.terminate_and_run();
    assert_eq!(boundary.counts.callbacks.load(Ordering::SeqCst), 1);
  }
}
