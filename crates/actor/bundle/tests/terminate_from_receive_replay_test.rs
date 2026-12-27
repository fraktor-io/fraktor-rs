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

//! Replays `terminate_from_receive_contract.qnt` on a real `ActorSystem`.

// #708: replays `../kernel/specs/interface/terminate_from_receive_contract.qnt` traces (written by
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
  action: String,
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

#[derive(Debug)]
struct Difference<'a> {
  action: &'a str,
  model: &'a [String],
  actual: &'a [String],
}

fn replay<'a>(seen: &'a [String], trace: &'a [State]) -> Result<(), Difference<'a>> {
  let actions = ["init", "deliver", "callTerminate", "returnFromReceive", "stopActor", "complete"];
  assert_eq!(trace.len(), actions.len());
  for (index, state) in trace.iter().enumerate() {
    assert_eq!(state.action, actions[index]);
    // Each action after init records one event. Completion also checks for extra wakeups.
    let actual = if index + 1 == trace.len() { seen } else { &seen[..index.min(seen.len())] };
    if state.log != actual {
      return Err(Difference { action: &state.action, model: &state.log, actual });
    }
  }
  Ok(())
}

#[test]
fn terminate_from_receive_replay() {
  replay(&observe(), &states(include_str!("terminate_from_receive_traces.json"))).unwrap();
}

#[test]
fn terminate_from_receive_replay_rejects_each_mutant() {
  let seen = observe();
  let early = states(include_str!("terminate_from_receive_terminate_completes_at_once_traces.json"));
  let diff = replay(&seen, &early).expect_err("termination is pending during receive");
  assert_eq!(diff.action, "callTerminate");
  assert_eq!(diff.model, ["receive", "terminate:completed"]);
  assert_eq!(diff.actual, ["receive", "terminate:pending"]);

  let skipped = states(include_str!("terminate_from_receive_no_post_stop_traces.json"));
  let diff = replay(&seen, &skipped).expect_err("the actor runs postStop");
  assert_eq!(diff.action, "stopActor");
  assert_eq!(diff.model, ["receive", "terminate:pending", "receiveReturns"]);
  assert_eq!(diff.actual, ["receive", "terminate:pending", "receiveReturns", "postStop"]);

  let twice = states(include_str!("terminate_from_receive_completes_twice_traces.json"));
  let diff = replay(&seen, &twice).expect_err("termination completes once");
  assert_eq!(diff.action, "complete");
  assert_eq!(diff.model, ["receive", "terminate:pending", "receiveReturns", "postStop", "terminated", "terminated"]);
  assert_eq!(diff.actual, ["receive", "terminate:pending", "receiveReturns", "postStop", "terminated"]);
}
