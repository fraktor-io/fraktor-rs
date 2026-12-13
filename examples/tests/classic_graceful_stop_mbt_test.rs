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
//! Replays the Quint traces of `classic_graceful_stop_example.qnt` on the example's coordinator.
//!
//! `job` sends a job while nothing is pending and drives the system until nothing is; the
//! `deliver*` actions deliver one message each with `run_one`. After each action the replay
//! compares the events seen so far and the number of delivered messages.

use std::{
  collections::BTreeMap,
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, actor_system::ActorSystem, ActorIdentity, Identify, Props},
  message::Message,
  pattern::{graceful_stop_with, GracefulStopFuture},
};
use fraktor_examples::classic_graceful_stop::{Coordinator, Shutdown};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use serde::Deserialize;

const TRACES: &str = include_str!("fixtures/classic_graceful_stop_example_traces.json");
const REFUSAL: &str = "service unavailable, shutting down";

#[derive(Deserialize)]
struct Row {
  action: String,
  seen: Vec<String>,
  deliveries: usize,
}

#[derive(Debug, PartialEq, Eq)]
struct Observed {
  seen: Vec<String>,
  deliveries: usize,
}

#[derive(Debug, PartialEq, Eq)]
struct Difference {
  run: String,
  index: usize,
  action: String,
  expected: Observed,
  actual: Observed,
}

struct Replay {
  system: ActorSystem,
  coordinator: ActorRef,
  worker: ActorRef,
  probe: ActorRef,
  replies: Arc<Mutex<Vec<Message>>>,
  stopped: Option<GracefulStopFuture>,
  seen: Vec<String>,
  deliveries: usize,
}

impl Replay {
  fn start() -> Self {
    let mut system = ActorSystem::new("GracefulStopReplay", Arc::new(ChannelBoundary::new()));
    let replies: Arc<Mutex<Vec<Message>>> = Arc::default();
    let probe = system.function_ref("probe", {
      let replies = Arc::clone(&replies);
      move |_, message| replies.lock().unwrap().push(message)
    });
    let coordinator =
      system.actor_of_named(Props::new(Coordinator::default), "coordinator").expect("coordinator starts");
    system.run_until_idle();
    system.actor_selection_from_string("/user/coordinator/worker").tell(Identify::new(1_u32), probe.clone());
    system.run_until_idle();
    let identity = replies.lock().unwrap().drain(..).find_map(|reply| reply.downcast_ref::<ActorIdentity>().cloned());
    let worker =
      identity.and_then(|identity| identity.actor_ref().cloned()).expect("the coordinator created its worker");
    Self { system, coordinator, worker, probe, replies, stopped: None, seen: Vec::new(), deliveries: 0 }
  }

  fn act(&mut self, action: &str) {
    match action {
      | "init" => {},
      | "job" => {
        self.coordinator.tell("job", self.probe.clone());
        while self.system.run_one() {
          self.deliveries += 1;
        }
      },
      | "shutdown" => {
        let timeout = TestTimeFactor::from_env().dilated(Duration::from_secs(5));
        self.stopped = Some(graceful_stop_with(&self.coordinator, timeout, Message::new(Shutdown)));
      },
      | "lateJob" => self.coordinator.tell("job", self.probe.clone()),
      | "deliverCoordinator" | "deliverWorker" => {
        if self.system.run_one() {
          self.deliveries += 1;
        }
      },
      | _ => panic!("unknown graceful stop action {action}"),
    }
    self.record();
  }

  fn record(&mut self) {
    let replies: Vec<Message> = self.replies.lock().unwrap().drain(..).collect();
    let refusals =
      replies.iter().filter(|reply| reply.downcast_ref::<&'static str>().is_some_and(|text| *text == REFUSAL));
    self.seen.extend(refusals.map(|_| String::from("refused")));
    let events = [
      ("worker-stopped", self.system.is_actor_terminated(&self.worker)),
      ("coordinator-stopped", self.system.is_actor_terminated(&self.coordinator)),
      (
        "graceful-stop-true",
        self.stopped.as_ref().is_some_and(|stopped| matches!(stopped.try_await_result(Duration::ZERO), Ok(true))),
      ),
    ];
    for (event, happened) in events {
      if happened && !self.seen.iter().any(|seen| seen == event) {
        self.seen.push(String::from(event));
      }
    }
  }

  fn observed(&self) -> Observed {
    Observed { seen: self.seen.clone(), deliveries: self.deliveries }
  }
}

impl Drop for Replay {
  fn drop(&mut self) {
    let _terminated = self.system.terminate();
    self.system.run_until_idle();
  }
}

fn replay(fixtures: &str) -> Result<(), Difference> {
  let runs: BTreeMap<String, Vec<Row>> = serde_json::from_str(fixtures).expect("decode Quint graceful stop traces");
  for (run, rows) in runs {
    let mut replay = Replay::start();
    for (index, row) in rows.into_iter().enumerate() {
      replay.act(&row.action);
      let expected = Observed { seen: row.seen, deliveries: row.deliveries };
      let actual = replay.observed();
      if expected != actual {
        return Err(Difference { run, index, action: row.action, expected, actual });
      }
    }
  }
  Ok(())
}

#[test]
fn classic_graceful_stop_replays() {
  replay(TRACES).expect("the real coordinator matches each Quint step");
}

#[test]
fn classic_graceful_stop_rejects_dropped_job() {
  let fixture = include_str!("fixtures/classic_graceful_stop_example_dropped_job_traces.json");
  let difference = replay(fixture).expect_err("the real coordinator passes the job to its worker");
  assert_eq!((difference.run.as_str(), difference.index, difference.action.as_str()), ("runningJobTest", 1, "job"));
  assert_eq!((difference.expected.deliveries, difference.actual.deliveries), (1, 2));
}

#[test]
fn classic_graceful_stop_rejects_unrefused_late_job() {
  let fixture = include_str!("fixtures/classic_graceful_stop_example_unrefused_late_job_traces.json");
  let difference = replay(fixture).expect_err("the real coordinator refuses a job while it shuts down");
  assert_eq!(
    (difference.run.as_str(), difference.index, difference.action.as_str()),
    ("gracefulStopTest", 6, "deliverCoordinator")
  );
  assert_eq!(difference.expected.seen, ["worker-stopped"]);
  assert_eq!(difference.actual.seen, ["worker-stopped", "refused"]);
}

#[test]
fn classic_graceful_stop_rejects_stop_on_shutdown() {
  let fixture = include_str!("fixtures/classic_graceful_stop_example_stop_on_shutdown_traces.json");
  let difference = replay(fixture).expect_err("the real coordinator waits for its worker's Terminated");
  assert_eq!(
    (difference.run.as_str(), difference.index, difference.action.as_str()),
    ("shutdownHandledTest", 2, "deliverCoordinator")
  );
  assert_eq!(difference.expected.seen, ["coordinator-stopped", "graceful-stop-true"]);
  assert!(difference.actual.seen.is_empty());
}
