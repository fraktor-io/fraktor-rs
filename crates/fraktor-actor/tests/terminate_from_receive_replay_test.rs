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

// #708: replays `specs/terminate_from_receive.qnt` traces (written by
// scripts/terminate_from_receive_traces.py). An actor calls `terminate()` on
// the system it shares with the test from its `receive`, while the test
// drives the system through a `WeakActorSystem`. Pekko's `terminate()` only
// starts the end (`ActorSystem.scala:1120-1148`), so the observer sees the
// `receive` return, then the actor's `postStop`, then `whenTerminated`
// complete once. Each state of the trace is what had happened by then, so
// each is a prefix of what the replay records.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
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
  terminate_from_receive_test: Vec<State>,
}

fn states(fixture: &str) -> Vec<State> {
  itf::from_str::<Traces>(fixture).expect("decode the terminate from receive traces").terminate_from_receive_test
}

/// Records each completion of `whenTerminated` it is woken for.
struct RecordsCompletion(Log);

impl Wake for RecordsCompletion {
  fn wake(self: Arc<Self>) {
    record(&self.0, "terminated");
  }
}

/// Calls `terminate()` on the shared system from its `receive`.
struct TerminatesFromReceive {
  system: Arc<Mutex<Option<ActorSystem>>>,
  log: Log,
}

impl Actor for TerminatesFromReceive {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    record(&self.log, "receive");
    let future = self.system.lock().unwrap().as_mut().expect("the shared system").terminate();
    record(&self.log, if future.is_completed() { "terminate:completed" } else { "terminate:pending" });
    record(&self.log, "receiveReturns");
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    record(&self.log, "postStop");
    Ok(())
  }
}

/// Runs an actor that calls `terminate()` from its `receive` and returns
/// what the observer saw, in order.
fn observe() -> Vec<String> {
  let log: Log = Log::default();
  let shared: Arc<Mutex<Option<ActorSystem>>> =
    Arc::new(Mutex::new(Some(ActorSystem::new("TerminateFromReceiveReplay", Arc::new(ChannelBoundary::new())))));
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
  let waker = Waker::from(Arc::new(RecordsCompletion(log.clone())));
  let mut polled = future.clone();
  weak.run_until_idle();
  assert!(matches!(Pin::new(&mut polled).poll(&mut Context::from_waker(&waker)), Poll::Pending));

  actor.tell("terminate", dead_letters);
  weak.run_until_idle();

  assert!(future.is_completed());
  let seen = log.lock().unwrap().clone();
  let system = shared.lock().unwrap().take();
  drop(system);
  seen
}

/// How what the observer saw differs from the run's states, or `None`. Each
/// state is what had happened by then, so each is a prefix of `seen`, and the
/// last is all of it.
fn difference(seen: &[String], states: &[State]) -> Option<String> {
  if let Some(state) = states.iter().find(|state| !seen.starts_with(&state.log)) {
    return Some(format!("the trace state {:?} is not what happened first: {seen:?}", state.log));
  }
  let last = &states.last().expect("the run has states").log;
  (seen != last.as_slice()).then(|| format!("the run ends at {last:?}, the system at {seen:?}"))
}

#[test]
fn terminate_from_receive_replay() {
  let seen = observe();
  if let Some(difference) = difference(&seen, &states(include_str!("terminate_from_receive_traces.json"))) {
    panic!("{difference}");
  }
}

// Negative controls (#858): each mutant, written by
// scripts/terminate_from_receive_traces.py, breaks one rule of the spec, and
// what the real system does is not its run.
#[test]
fn terminate_from_receive_replay_rejects_each_mutant() {
  let seen = observe();
  for (variant, fixture) in [
    ("terminate_completes_at_once", include_str!("terminate_from_receive_terminate_completes_at_once_traces.json")),
    ("no_post_stop", include_str!("terminate_from_receive_no_post_stop_traces.json")),
    ("completes_twice", include_str!("terminate_from_receive_completes_twice_traces.json")),
  ] {
    let difference = difference(&seen, &states(fixture));
    assert!(difference.as_deref().is_some_and(|text| text.starts_with("the trace state")), "{variant}: {difference:?}");
  }
}
