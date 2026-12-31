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

//! Replays `specs/interface/stream_test_kit_contract.qnt` on real materializers (#3886).
//!
//! The assertion runs on a thread of its own. Its block waits until the replay ends it, so that the replay sees
//! whether the call has reached the block, and whether it still waits after the block.

use std::{
  env,
  panic::{catch_unwind, AssertUnwindSafe},
  sync::{
    mpsc::{self, Receiver, RecvTimeoutError, Sender},
    Arc,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_stream_kernel::kernel::{
  dsl::{Flow, Source},
  materializer::StreamMaterializer,
  stage_actor::{StreamSupervisorCommand, StreamSupervisorReply},
};
use fraktor_stream_testkit::testkit::{StreamTestKit, TestPublisher, TestSink, TestSubscriber};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::Result as ReplayResult;
use serde::{Deserialize, Serialize};

use crate::{
  stream_system::StreamSystem,
  stream_test_kit::mbt_support_test::{assert_rejects_run_mutants, pick, replay_mbt},
};

const SPEC: &str = "specs/interface/stream_test_kit_contract.qnt";

/// The runs of the spec, with their numbers of states.
const RUNS: &[(&str, usize)] = &[
  ("stopsTheStreamsThatRanBeforeTest", 8),
  ("waitsForTheStreamsOfTheBlockTest", 7),
  ("namesTheStreamsThatAreLeftTest", 8),
  ("passesOverADirectConnectionTest", 4),
  ("failsWithoutAnAnswerTest", 7),
  ("onlyRunsTheBlockWithoutASupervisorTest", 3),
];

const MUTANTS: &[(&str, &str)] = &[
  // The behavior before #3886: a stream that ran before the block runs on in it.
  ("mutantOmitsTheStopTest", "step 2 Begin.hosted: expected 1, got 0"),
  ("mutantShutsDownTest", "step 2 Begin.isShutDown: expected true, got false"),
  (
    "mutantIgnoresTheMissingAnswerTest",
    "step 2 Begin.call: expected {\"tag\":\"Block\"}, got {\"tag\":\"NotStopped\"}",
  ),
  ("mutantNeedsASupervisorTest", "step 1 Begin.call: expected {\"tag\":\"NotStopped\"}, got {\"tag\":\"Block\"}"),
  ("mutantOmitsTheCheckTest", "step 3 EndBlock.call: expected {\"tag\":\"Returned\"}, got {\"tag\":\"Waiting\"}"),
  ("mutantStopsAfterTheBlockTest", "step 3 EndBlock.call: expected {\"tag\":\"Returned\"}, got {\"tag\":\"Waiting\"}"),
  // The behavior before #3886: the call waits for every boundary that the materializer retains.
  ("mutantCountsDirectTest", "step 3 EndBlock.call: expected {\"tag\":\"Waiting\"}, got {\"tag\":\"Returned\"}"),
  // The behavior before #3886: a materializer that is shut down retains nothing, so the call returns.
  ("mutantPassesAfterShutDownTest", "step 3 EndBlock.call: expected {\"tag\":\"Returned\"}, got {\"tag\":\"Waiting\"}"),
  (
    "mutantForgivesTheLeftOverTest",
    "step 4 TimeOut.call: expected {\"tag\":\"Returned\"}, got {\"tag\":\"LeftOver\",\"value\":1}",
  ),
];

/// The time for the check. Long enough to end the streams of a run in it.
const CHECK: Duration = Duration::from_secs(2);
/// A call that has not returned after so long waits. It asks for the children every 100 ms.
const STILL_WAITS: Duration = Duration::from_millis(300);
/// The limit of what must happen.
const WAIT: Duration = Duration::from_secs(10);

fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR").ok().and_then(|value| value.trim().parse::<f64>().ok());
  duration.mul_f64(factor.filter(|factor| factor.is_finite() && *factor > 1.0).unwrap_or(1.0))
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Host {
  Supervised,
  Unsupervised,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Wiring {
  Hosted,
  Direct,
}

/// What the call of the assertion does, or how it has ended.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "tag", content = "value")]
enum Call {
  NotCalled,
  Block,
  Waiting,
  Returned,
  LeftOver(usize),
  NotStopped,
  NotChecked,
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Seen {
  call: Call,
  hosted: usize,
  direct: usize,
  is_shut_down: bool,
}

/// What the thread of the call reports.
enum Report {
  BlockRuns,
  Returned,
  Failed(String),
}

/// A call that has not ended.
struct Running {
  reports: Receiver<Report>,
  end_block: Sender<()>,
}

struct Stream {
  upstream: Arc<TestPublisher<i32>>,
  probe: Arc<TestSubscriber<i32>>,
}

impl Stream {
  fn run(mat: &StreamMaterializer, wiring: Wiring) -> Self {
    let upstream = TestPublisher::<i32>::probe();
    let source = Source::from_publisher(upstream.clone());
    let probe = match wiring {
      | Wiring::Hosted => source.via(Flow::from_function(|element: i32| element)).run_with(&TestSink::probe(), mat),
      | Wiring::Direct => source.run_with(&TestSink::probe(), mat),
    };
    let stream = Self { upstream, probe: probe.expect("the stream runs") };
    stream.pass_an_element();
    stream
  }

  fn pass_an_element(&self) {
    self.probe.request(1);
    self.upstream.send_next(1);
    self.probe.expect_next(1);
  }
}

struct World {
  mat: Arc<StreamMaterializer>,
  /// Runs the actors of `mat`.
  _system: Option<StreamSystem>,
  call: Call,
  running: Option<Running>,
  hosted: Vec<(Stream, ActorRef)>,
  direct: Vec<Stream>,
}

impl World {
  fn new(host: Host) -> Self {
    let system = (host == Host::Supervised).then(StreamSystem::start);
    let mat = system.as_ref().map_or_else(StreamMaterializer::defaults, |system| StreamMaterializer::clone(system));
    Self {
      mat: Arc::new(mat),
      _system: system,
      call: Call::NotCalled,
      running: None,
      hosted: Vec::new(),
      direct: Vec::new(),
    }
  }

  /// The actors that run the streams of the materializer (`StreamSupervisor.GetChildren`).
  fn children(&self) -> Vec<ActorRef> {
    let supervisor = self.mat.supervisor().expect("a supervised materializer").actor_ref();
    let answer = supervisor.ask(StreamSupervisorCommand::GetChildren).await_result(dilated(WAIT));
    match answer.downcast_ref::<StreamSupervisorReply>() {
      | Some(StreamSupervisorReply::Children(children)) => children.clone(),
      | other => panic!("expected Children, got {other:?}"),
    }
  }

  fn start(&mut self, wiring: Wiring) {
    let before = self.children();
    let stream = Stream::run(&self.mat, wiring);
    let new: Vec<_> = self.children().into_iter().filter(|child| !before.contains(child)).collect();
    match wiring {
      | Wiring::Hosted => {
        let [actor] = new.as_slice() else { panic!("one actor runs the stream, not {new:?}") };
        self.hosted.push((stream, actor.clone()));
      },
      | Wiring::Direct => {
        // The actor of the empty island stops at once (`ActorGraphInterpreter.scala:1003-1009`).
        assert!(new.iter().all(ends), "{new:?}");
        self.direct.push(stream);
      },
    }
  }

  fn finish(&mut self) {
    let (stream, actor) = self.hosted.pop().expect("a stream with an actor");
    stream.upstream.send_complete();
    stream.probe.expect_complete();
    assert!(ends(&actor), "{actor} still runs");
    if self.call == Call::Waiting {
      self.await_the_check();
    }
  }

  fn shut_down(&mut self) {
    self.mat.shutdown();
    let supervisor = self.mat.supervisor().expect("a supervised materializer").actor_ref();
    assert!(ends(supervisor), "{supervisor} still runs");
  }

  fn begin(&mut self) {
    let (report, reports) = mpsc::channel();
    let (end_block, block_ends) = mpsc::channel();
    let mat = Arc::clone(&self.mat);
    thread::spawn(move || {
      let call = || {
        StreamTestKit::assert_all_stages_stopped_within(&mat, CHECK, || {
          report.send(Report::BlockRuns).expect("the replay listens");
          // A replay that has diverged ends the block without a word.
          block_ends.recv().unwrap_or_default();
        });
      };
      let end = match catch_unwind(AssertUnwindSafe(call)) {
        | Ok(()) => Report::Returned,
        | Err(panic) => Report::Failed(panic.downcast_ref::<String>().cloned().unwrap_or_default()),
      };
      // A replay that has diverged has nobody left to hear of it.
      drop(report.send(end));
    });
    self.running = Some(Running { reports, end_block });
    self.receive(WAIT);
    if self.call == Call::Block {
      // `StoppedChildren` answers that the stop is requested. A stream that nobody stops keeps its actor.
      let limit = Instant::now() + dilated(CHECK);
      while self.running_hosted() > 0 && Instant::now() < limit {
        thread::sleep(dilated(Duration::from_millis(1)));
      }
    }
  }

  fn end_block(&mut self) {
    self.running.as_ref().expect("a call").end_block.send(()).expect("the block runs");
    self.call = Call::Waiting;
    self.await_the_check();
  }

  /// Notes whether the call returns now. It must when no actor is left.
  fn await_the_check(&mut self) {
    self.receive(STILL_WAITS);
  }

  fn time_out(&mut self) {
    self.receive(WAIT);
  }

  /// Notes what the call reports within `limit`.
  fn receive(&mut self, limit: Duration) {
    let reports = &self.running.as_ref().expect("a call").reports;
    self.call = match reports.recv_timeout(dilated(limit)) {
      | Ok(Report::BlockRuns) => Call::Block,
      | Ok(Report::Returned) => Call::Returned,
      | Ok(Report::Failed(message)) => self.failed(&message),
      | Err(RecvTimeoutError::Timeout) => return,
      | Err(RecvTimeoutError::Disconnected) => panic!("the call ends without a report"),
    };
  }

  fn failed(&self, message: &str) -> Call {
    let names = message.strip_prefix("expected no StreamSupervisor children, but got [");
    if let Some(names) = names.and_then(|rest| rest.strip_suffix(']')) {
      let mut names: Vec<_> = names.split(", ").map(str::to_owned).collect();
      let mut left: Vec<_> = self.children().iter().map(ToString::to_string).collect();
      names.sort();
      left.sort();
      assert_eq!(names, left, "the message names the children that are left");
      Call::LeftOver(left.len())
    } else if message.starts_with("the stream supervisor did not answer StopChildren") {
      Call::NotStopped
    } else if message.starts_with("the stream supervisor did not answer GetChildren") {
      Call::NotChecked
    } else {
      panic!("unexpected failure: {message}")
    }
  }

  fn running_hosted(&self) -> usize {
    self.hosted.iter().filter(|(_, actor)| !actor.is_terminated()).count()
  }

  fn seen(&self) -> Seen {
    self.direct.iter().for_each(Stream::pass_an_element);
    Seen {
      call: self.call,
      hosted: self.running_hosted(),
      direct: self.direct.len(),
      is_shut_down: self.mat.is_shutdown(),
    }
  }
}

/// Whether `actor` terminates.
fn ends(actor: &ActorRef) -> bool {
  let limit = Instant::now() + dilated(WAIT);
  while !actor.is_terminated() && Instant::now() < limit {
    thread::sleep(dilated(Duration::from_millis(1)));
  }
  actor.is_terminated()
}

#[derive(Default)]
struct TestKitCall(Option<World>);

impl ReplayDriver for TestKitCall {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    if step.action_taken() == "Init" {
      self.0 = Some(World::new(pick(step, "host")));
      return Ok(());
    }
    let world = self.0.as_mut().expect("`Init` comes first");
    match step.action_taken() {
      | "Start" => world.start(pick(step, "wiring")),
      | "Finish" => world.finish(),
      | "ShutDown" => world.shut_down(),
      | "Begin" => world.begin(),
      | "EndBlock" => world.end_block(),
      | "TimeOut" => world.time_out(),
      | other => panic!("unknown action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    Ok(self.0.as_ref().expect("`Init` comes first").seen())
  }
}

#[test]
#[ignore = "MBT replay: requires quint CLI"]
fn stream_test_kit_replays_all_runs() {
  replay_mbt(SPEC, RUNS, TestKitCall::default);
}

#[test]
#[ignore = "MBT negative control: requires quint CLI"]
fn stream_test_kit_rejects_mutants() {
  assert_rejects_run_mutants(SPEC, MUTANTS, TestKitCall::default);
}
