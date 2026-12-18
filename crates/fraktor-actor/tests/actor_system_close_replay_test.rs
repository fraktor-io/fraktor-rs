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

// #849: replays `specs/actor_system_close.qnt` traces (written by
// scripts/actor_system_close_traces.py). A termination hook in the system
// branch does not answer before `terminate()` returns. `close()` is called
// on a system with no wait driver attached, and another thread answers for
// the hook once `close()` is waiting. Pekko's `close()` waits at most
// `close-actor-system-timeout` while the dispatcher threads finish the end
// (`ActorSystem.scala:1137-1141`, `reference.conf:1305-1309`), so the
// observer sees the hook's notice, the answer, the hook's
// `TerminationHookDone`, the end of the system, and then `close()` return.
// When nobody answers, `close()` gives up at the limit read from the setup.
// Each state of a trace is what had happened by then, so each is a prefix of
// what the replay records.

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::CoordinatedShutdownSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::{blocking::TerminationWaitError, ActorSystem};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::SupervisorStrategy;
use fraktor_actor_kernel::kernel::actor::{
  system_guardian::{RegisterTerminationHook, TerminationHook, TerminationHookDone},
  Actor, ActorContext, Props,
};
use fraktor_actor_kernel::kernel::message::Message;
use serde::Deserialize;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
type Log = Arc<Mutex<Vec<String>>>;

fn record(log: &Log, entry: &str) {
  log.lock().unwrap().push(entry.to_string());
}

#[derive(Deserialize)]
struct State {
  log: Vec<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  close_drives_to_the_end_test: Vec<State>,
  close_times_out_test: Vec<State>,
}

fn traces(fixture: &str) -> Traces {
  itf::from_str::<Traces>(fixture).expect("decode the actor system close traces")
}

/// Registers itself as a termination hook, and answers its notice only when
/// told `release`.
struct Hook {
  system_guardian: ActorRef,
  notified: Sender<()>,
  log: Log,
}

impl Actor for Hook {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.tell(&self.system_guardian, RegisterTerminationHook);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<TerminationHook>() {
      record(&self.log, "hook");
      self.notified.send(()).expect("the test listens for the notice");
    } else if message == "release" {
      record(&self.log, "hookDone");
      context.tell(&self.system_guardian, TerminationHookDone);
    };
    Ok(())
  }
}

struct Closing {
  system: ActorSystem,
  hook: ActorRef,
  notified: Receiver<()>,
  log: Log,
}

/// A system whose `close()` waits at most `limit`, with one termination hook
/// in its system branch and no wait driver.
fn closing(name: &str, limit: Duration) -> Closing {
  let log = Log::default();
  let setup = ActorSystemSetup::empty()
    .with_setup(CoordinatedShutdownSettings::defaults().with_close_actor_system_timeout(limit));
  let mut system = ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup);
  let system_guardian = system.resolve_actor_ref(&system.dead_letters().path().parent().with_child("system"));
  let holder = system.function_ref("holder", |_: Option<&ActorRef>, _: Message| {});
  let (notifier, notified) = mpsc::channel();
  let hook = system
    .downgrade()
    .try_spawn_child(
      &holder,
      Props::new({
        let log = log.clone();
        move || Hook { system_guardian: system_guardian.clone(), notified: notifier.clone(), log: log.clone() }
      }),
      Some("hook"),
      SupervisorStrategy::default_strategy(),
    )
    .expect("the live holder takes the hook");
  system
    .register_on_termination({
      let log = log.clone();
      move || record(&log, "terminated")
    })
    .expect("a running system takes a termination callback");
  system.run_until_idle();
  Closing { system, hook, notified, log }
}

fn record_close(log: &Log, result: Result<(), TerminationWaitError>) {
  record(log, if result.is_ok() { "closeOk" } else { "closeTimedOut" });
}

/// Calls `close()` and answers for the hook from another thread once
/// `terminate()` has handed it its notice. Returns what the observer saw.
fn observe_answered_close() -> Vec<String> {
  let Closing { mut system, hook, notified, log } = closing("ActorSystemCloseDrives", Duration::from_secs(10));
  let dead_letters = system.dead_letters();
  let answerer = thread::spawn({
    let log = log.clone();
    move || {
      notified.recv().expect("terminate() notifies the hook");
      // `terminate()` returns as soon as no work is left, which is well
      // before this.
      thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(100)));
      record(&log, "answer");
      hook.tell("release", dead_letters);
    }
  });
  let result = system.close();
  record_close(&log, result);
  answerer.join().expect("the answering thread returns");
  let seen = log.lock().unwrap().clone();
  assert!(system.when_terminated().is_completed());
  seen
}

/// Calls `close()` while nobody answers for the hook. Returns what the
/// observer saw by the time `close()` returned.
fn observe_unanswered_close() -> Vec<String> {
  let factor = TestTimeFactor::from_env();
  let limit = factor.dilated(Duration::from_millis(50));
  let Closing { mut system, hook, notified: _notified, log } = closing("ActorSystemCloseTimesOut", limit);
  let started = Instant::now();
  let result = system.close();
  let waited = started.elapsed();
  assert_eq!(result, Err(TerminationWaitError::WaitTimedOut));
  assert!(
    waited >= limit && waited < factor.dilated(Duration::from_secs(10)),
    "close() waits the limit of its setup, {limit:?}, not {waited:?}"
  );
  record_close(&log, result);
  let seen = log.lock().unwrap().clone();
  assert!(!system.when_terminated().is_completed());
  hook.tell("release", system.dead_letters());
  system.run_until_idle();
  assert!(system.when_terminated().is_completed());
  seen
}

/// How what the observer saw differs from the run's states, or `None`. Each
/// state is what had happened by then, so each is a prefix of `seen`, and the
/// last is all of it.
fn difference(seen: &[String], states: &[State]) -> Result<(), String> {
  for state in states {
    if !seen.starts_with(&state.log) {
      return Err(format!("the trace state {:?} is not what happened first: {seen:?}", state.log));
    }
  }
  let last = &states.last().expect("the run has states").log;
  if seen != last.as_slice() {
    return Err(format!("the run ends at {last:?}, the system at {seen:?}"));
  }
  Ok(())
}

#[test]
fn actor_system_close_replay_drives_to_the_end() {
  let traces = traces(include_str!("actor_system_close_traces.json"));
  if let Err(difference) = difference(&observe_answered_close(), &traces.close_drives_to_the_end_test) {
    panic!("closeDrivesToTheEndTest: {difference}");
  }
}

#[test]
fn actor_system_close_replay_times_out() {
  let traces = traces(include_str!("actor_system_close_traces.json"));
  if let Err(difference) = difference(&observe_unanswered_close(), &traces.close_times_out_test) {
    panic!("closeTimesOutTest: {difference}");
  }
}

// Negative controls: each mutant, written by
// scripts/actor_system_close_traces.py, breaks one rule of the spec, and what
// the real system does is not its run.

// The wait does not run the system, so the answer waits until the limit.
#[test]
fn actor_system_close_replay_rejects_a_wait_that_does_not_drive() {
  let does_not_drive = traces(include_str!("actor_system_close_does_not_drive_traces.json"));
  let rejected = difference(&observe_answered_close(), &does_not_drive.close_drives_to_the_end_test).err();
  assert!(rejected.as_deref().is_some_and(|text| text.starts_with("the trace state")), "does_not_drive: {rejected:?}");
}

// The wait has no limit, so an unanswered close never returns.
#[test]
fn actor_system_close_replay_rejects_a_wait_without_a_limit() {
  let never_times_out = traces(include_str!("actor_system_close_never_times_out_traces.json"));
  let rejected = difference(&observe_unanswered_close(), &never_times_out.close_times_out_test).err();
  assert!(rejected.as_deref().is_some_and(|text| text.starts_with("the run ends at")), "never_times_out: {rejected:?}");
}
