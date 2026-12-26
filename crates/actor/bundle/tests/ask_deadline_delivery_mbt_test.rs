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

//! Replays the named runs of `../kernel/specs/interface/ask_deadline_delivery_contract.qnt` (#1501) against
//! a real `ActorSystem` and the standard library's real-time ask deadline
//! timer.
//!
//! Each `submitBlockedWatcher` / `submitBlockedPipe` starts an ask whose
//! `function_ref` watcher or `pipe_to` recipient blocks on an external signal
//! until `releaseBlocked` frees it. `submitFastAsk` starts another ask with
//! both a non-blocking watcher and a non-blocking `pipe_to` recipient and
//! verifies that both `Terminated` and `Status::failure(AskTimeoutException)`
//! arrive within the timeout window even while more than two earlier
//! `function_ref` deliveries remain blocked.

use core::time::Duration;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::{
  collections::VecDeque,
  sync::{mpsc, Arc, Mutex},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, actor_system::ActorSystem, Status, Terminated},
  message::Message,
  pattern::AskFuture,
  routing::AskTimeoutException,
  timing::timeout::Timeout,
};
use serde::Deserialize;

const ASK_TIMEOUT: Duration = Duration::from_millis(30);
const DELIVERY_WAIT: Duration = Duration::from_millis(800);
const HANDLER_GUARD_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Observation {
  submitted_blocked: i64,
  started_blocked: i64,
  finished_blocked: i64,
  submitted_fast: i64,
  delivered_fast: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Step {
  action: String,
  submitted_blocked: i64,
  started_blocked: i64,
  finished_blocked: i64,
  submitted_fast: i64,
  delivered_fast: i64,
}

impl Step {
  fn observation(&self) -> Observation {
    Observation {
      submitted_blocked: self.submitted_blocked,
      started_blocked: self.started_blocked,
      finished_blocked: self.finished_blocked,
      submitted_fast: self.submitted_fast,
      delivered_fast: self.delivered_fast,
    }
  }
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Traces {
  fast_ask_delivered_while_two_watchers_block_test: Vec<Step>,
  fast_ask_delivered_while_watcher_and_pipe_block_test: Vec<Step>,
  three_blocked_and_two_fast_asks_all_progress_test: Vec<Step>,
  idle_worker_reused_and_excess_retired_test: Vec<Step>,
}

#[derive(Debug)]
struct Difference {
  action: String,
  model: Observation,
  actual: Observation,
}

struct BlockedHandle {
  release: mpsc::Sender<()>,
  exited: mpsc::Receiver<()>,
}

struct Replay {
  system: ActorSystem,
  responder: ActorRef,
  captured_sender: Arc<Mutex<Option<ActorRef>>>,
  kept_futures: Vec<AskFuture>,
  blocked_handles: VecDeque<BlockedHandle>,
  next_id: usize,
  obs: Observation,
}

impl Drop for Replay {
  fn drop(&mut self) {
    while let Some(handle) = self.blocked_handles.pop_front() {
      let _sent = handle.release.send(());
      let _exited = handle.exited.recv_timeout(TestTimeFactor::from_env().dilated(DELIVERY_WAIT));
    }
  }
}

impl Replay {
  fn new(name: &str) -> Self {
    let mut system = ActorSystem::new(name, Arc::new(ChannelBoundary::new()));
    let captured_sender = Arc::new(Mutex::new(None));
    let capture = Arc::clone(&captured_sender);
    let responder = system.function_ref("responder", move |sender: Option<&ActorRef>, _: Message| {
      *capture.lock().expect("sender lock") = sender.cloned();
    });
    Self {
      system,
      responder,
      captured_sender,
      kept_futures: Vec::new(),
      blocked_handles: VecDeque::new(),
      next_id: 0,
      obs: Observation::default(),
    }
  }

  fn next_name(&mut self, prefix: &str) -> String {
    let id = self.next_id;
    self.next_id += 1;
    format!("{prefix}-{id}")
  }

  fn take_replier(&self) -> ActorRef {
    self.captured_sender.lock().expect("sender lock").take().expect("responder should capture the ask reply handle")
  }

  fn submit_blocked(&mut self, as_pipe: bool) {
    self.obs.submitted_blocked += 1;
    let (entered_tx, entered_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let (exited_tx, exited_rx) = mpsc::channel::<()>();
    let release_rx = Mutex::new(release_rx);
    let name = self.next_name(if as_pipe { "blocked-pipe" } else { "blocked-watcher" });
    let blocker = self.system.function_ref(&name, move |_: Option<&ActorRef>, _: Message| {
      let _sent = entered_tx.send(());
      let _released = release_rx
        .lock()
        .expect("release lock")
        .recv_timeout(TestTimeFactor::from_env().dilated(HANDLER_GUARD_TIMEOUT));
      let _done = exited_tx.send(());
    });

    let future =
      self.responder.ask_with_timeout("blocked-ask", Timeout::new(TestTimeFactor::from_env().dilated(ASK_TIMEOUT)));
    let replier = self.take_replier();
    if as_pipe {
      future.pipe_to(blocker);
    } else {
      self.system.watch(&blocker, &replier);
    }
    self.kept_futures.push(future);

    if entered_rx.recv_timeout(TestTimeFactor::from_env().dilated(DELIVERY_WAIT)).is_ok() {
      self.obs.started_blocked += 1;
      self.blocked_handles.push_back(BlockedHandle { release: release_tx, exited: exited_rx });
    } else {
      let _sent = release_tx.send(());
    }
  }

  fn submit_fast_ask(&mut self) {
    self.obs.submitted_fast += 1;
    let (watch_tx, watch_rx) = mpsc::channel::<bool>();
    let (pipe_tx, pipe_rx) = mpsc::channel::<bool>();
    let watcher_name = self.next_name("fast-watcher");
    let pipe_name = self.next_name("fast-pipe");

    let watcher = self.system.function_ref(&watcher_name, move |_: Option<&ActorRef>, message: Message| {
      let _sent = watch_tx.send(message.downcast_ref::<Terminated>().is_some());
    });
    let pipe_recipient = self.system.function_ref(&pipe_name, move |_: Option<&ActorRef>, message: Message| {
      let is_timeout_failure = message
        .downcast_ref::<Status>()
        .and_then(Status::cause)
        .is_some_and(|cause| cause.downcast_ref::<AskTimeoutException>().is_some());
      let _sent = pipe_tx.send(is_timeout_failure);
    });

    let future =
      self.responder.ask_with_timeout("fast-ask", Timeout::new(TestTimeFactor::from_env().dilated(ASK_TIMEOUT)));
    let replier = self.take_replier();
    self.system.watch(&watcher, &replier);
    future.pipe_to(pipe_recipient);
    self.kept_futures.push(future);

    let got_terminated = watch_rx.recv_timeout(TestTimeFactor::from_env().dilated(DELIVERY_WAIT)) == Ok(true);
    let got_pipe_failure = pipe_rx.recv_timeout(TestTimeFactor::from_env().dilated(DELIVERY_WAIT)) == Ok(true);
    if got_terminated && got_pipe_failure {
      self.obs.delivered_fast += 1;
    }
  }

  fn release_blocked(&mut self) {
    let handle = self.blocked_handles.pop_front().expect("releaseBlocked requires an active blocked delivery");
    let _sent = handle.release.send(());
    handle
      .exited
      .recv_timeout(TestTimeFactor::from_env().dilated(DELIVERY_WAIT))
      .expect("released handler should exit promptly");
    self.obs.finished_blocked += 1;
  }

  fn run(&mut self, steps: &[Step]) -> Result<(), Difference> {
    for step in steps {
      match step.action.as_str() {
        | "init" => {},
        | "submitBlockedWatcher" => self.submit_blocked(false),
        | "submitBlockedPipe" => self.submit_blocked(true),
        | "submitFastAsk" => self.submit_fast_ask(),
        | "releaseBlocked" => self.release_blocked(),
        | "retireIdleWorker" => {},
        | other => panic!("unexpected action {other}"),
      }
      let expected = step.observation();
      if self.obs != expected {
        return Err(Difference { action: step.action.clone(), model: expected, actual: self.obs.clone() });
      }
    }
    Ok(())
  }
}

#[test]
fn ask_deadline_delivery_replays_the_runs() {
  let traces: Traces = itf::from_str(include_str!("ask_deadline_delivery_traces.json"))
    .expect("ask_deadline_delivery_traces.json should parse");
  let runs = [
    ("fastAskDeliveredWhileTwoWatchersBlockTest", &traces.fast_ask_delivered_while_two_watchers_block_test),
    ("fastAskDeliveredWhileWatcherAndPipeBlockTest", &traces.fast_ask_delivered_while_watcher_and_pipe_block_test),
    ("threeBlockedAndTwoFastAsksAllProgressTest", &traces.three_blocked_and_two_fast_asks_all_progress_test),
    ("idleWorkerReusedAndExcessRetiredTest", &traces.idle_worker_reused_and_excess_retired_test),
  ];
  for (name, steps) in runs {
    assert!(!steps.is_empty(), "{name} trace should not be empty");
    let mut replay = Replay::new(name);
    if let Err(diff) = replay.run(steps) {
      panic!("{name} diverged at action `{}`: model={:?}, actual={:?}", diff.action, diff.model, diff.actual);
    }
  }
}

#[test]
fn ask_deadline_delivery_rejects_fixed_pool_starvation_mutant() {
  let traces: Traces = itf::from_str(include_str!("ask_deadline_delivery_fixed_pool_starves_fast_ask_traces.json"))
    .expect("mutant fixture should parse");
  let steps = &traces.fast_ask_delivered_while_watcher_and_pipe_block_test;
  assert!(!steps.is_empty(), "mutant trace should not be empty");
  let mut replay = Replay::new("fixed-pool-starvation-mutant");
  let diff = replay.run(steps).expect_err("real implementation must reject the fixed-pool starvation mutant");
  assert_eq!(diff.action, "submitFastAsk");
  assert_eq!(diff.model.delivered_fast, 0);
  assert_eq!(diff.actual.delivered_fast, 1);
}
