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

//! Replays `specs/boundary/tokio_tcp_connection_boundary.qnt` on a real connection (#3310).

use std::{cell::RefCell, collections::BTreeSet, fmt, io, rc::Rc};

use fraktor_stream_port::tcp::{TcpCloseCommand, TcpConnectionEvent};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as QuintResult, State, Step,
};
use serde::Deserialize;

use crate::scene::{PeerView, Scene, BIG};

const SPEC: &str = "specs/boundary/tokio_tcp_connection_boundary.qnt";
const MAIN: &str = "tokio_tcp_connection_boundary";
const ACTIONS: [&str; 15] = [
  "init",
  "smallWrite",
  "bigWrite",
  "secondWrite",
  "peerDrains",
  "resume",
  "peerSends",
  "peerEnds",
  "peerResets",
  "halfClose",
  "fullClose",
  "abort",
  "afterEnd",
  "streamLeaves",
  "runtimeStops",
];

#[derive(Clone, Copy, Debug, PartialEq, Deserialize)]
#[serde(tag = "tag")]
enum Report {
  #[serde(rename = "NoReport")]
  Nothing,
  PeerClosed,
  ConfirmedClosed,
  Closed,
  Aborted,
  ErrorClosed,
}

#[derive(Clone, Copy, Debug, PartialEq, Deserialize)]
struct Seen {
  accepted: usize,
  refused: usize,
  acks: usize,
  received: usize,
  report: Report,
}

#[derive(Clone, Copy, Debug, PartialEq, Deserialize)]
#[serde(tag = "tag")]
enum Task {
  Serving,
  Ended,
}

/// What the connection shows, or has to show.
#[derive(Clone, Copy, Debug, PartialEq, Deserialize)]
struct Outside {
  seen: Seen,
  peer: PeerView,
  /// Whether the stream still has the port, and so can see `seen`.
  held: bool,
  task: Task,
}

impl Outside {
  /// Tells whether the two look the same to everybody who can still look.
  fn matches(&self, other: &Self) -> bool {
    let is_seen = !self.held || self.seen == other.seen;
    is_seen && (self.peer, self.held, self.task) == (other.peer, other.held, other.task)
  }
}

#[derive(Debug, PartialEq)]
struct Mismatch {
  action: String,
  field: &'static str,
  expected: String,
  actual: String,
}

fn seen(scene: &Scene) -> Seen {
  let report = match scene.reports.last() {
    | None => Report::Nothing,
    | Some(TcpConnectionEvent::PeerClosed) => Report::PeerClosed,
    | Some(TcpConnectionEvent::ConfirmedClosed) => Report::ConfirmedClosed,
    | Some(TcpConnectionEvent::Closed) => Report::Closed,
    | Some(TcpConnectionEvent::Aborted) => Report::Aborted,
    | Some(TcpConnectionEvent::ErrorClosed(_)) => Report::ErrorClosed,
    | Some(event) => panic!("not a report: {event:?}"),
  };
  Seen { accepted: scene.accepted, refused: scene.refused, acks: scene.acks, received: scene.received.len(), report }
}

fn outside(scene: &Scene) -> Outside {
  let task = if scene.has_task() { Task::Serving } else { Task::Ended };
  Outside { seen: seen(scene), peer: scene.peer_view, held: scene.port.is_some(), task }
}

struct Stage {
  scene: Scene,
  action: String,
  played: BTreeSet<String>,
  mismatch: Option<Mismatch>,
}

impl Stage {
  /// Lets the connection run until it looks like the specification, and keeps the first field that
  /// never does.
  fn compare(&mut self, expected: Outside) -> bool {
    // A peer that read during a big write would let that write through, and macOS sometimes loses the
    // reset that follows one.
    let is_draining = matches!(&self.action[..], "peerDrains" | "mutantHalfCloseLeaves" | "mutantPeerEndCuts");
    let is_same = self.scene.settle(|scene| {
      if is_draining || expected.seen.acks == expected.seen.accepted {
        scene.peer_reads();
      }
      // The acknowledgement comes once the system has the bytes, before the peer has read them all.
      let is_drained = !is_draining || scene.peer_received == scene.written;
      is_drained && expected.matches(&outside(scene))
    });
    if is_same {
      return true;
    }
    let actual = outside(&self.scene);
    // Nobody can see the events once the stream is gone.
    let seen = if expected.held { actual.seen } else { expected.seen };
    let fields = [
      ("refused", format!("{:?}", expected.seen.refused), format!("{:?}", seen.refused)),
      ("accepted", format!("{:?}", expected.seen.accepted), format!("{:?}", seen.accepted)),
      ("report", format!("{:?}", expected.seen.report), format!("{:?}", seen.report)),
      ("acks", format!("{:?}", expected.seen.acks), format!("{:?}", seen.acks)),
      ("received", format!("{:?}", expected.seen.received), format!("{:?}", seen.received)),
      ("task", format!("{:?}", expected.task), format!("{:?}", actual.task)),
      ("peer", format!("{:?}", expected.peer), format!("{:?}", actual.peer)),
    ];
    self.mismatch = fields
      .into_iter()
      .find(|(_, expected, actual)| expected != actual)
      .map(|(field, expected, actual)| Mismatch { action: self.action.clone(), field, expected, actual });
    false
  }
}

/// The state of the specification, or the stage that has to reach it.
#[derive(Deserialize)]
#[serde(from = "Outside")]
struct Observation {
  outside: Outside,
  stage: Option<Rc<RefCell<Stage>>>,
}

impl From<Outside> for Observation {
  fn from(outside: Outside) -> Self {
    Self { outside, stage: None }
  }
}

impl fmt::Debug for Observation {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    self.outside.fmt(f)
  }
}

impl PartialEq for Observation {
  fn eq(&self, other: &Self) -> bool {
    let (expected, stage) = match (&self.stage, &other.stage) {
      | (None, Some(stage)) => (self, stage),
      | (Some(stage), None) => (other, stage),
      | _ => panic!("one side has to be the connection"),
    };
    stage.borrow_mut().compare(expected.outside)
  }
}

struct ConnectionDriver(Rc<RefCell<Stage>>);

impl ReplayDriver for ConnectionDriver {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], ..ReplayConfig::default() }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let mut stage = self.0.borrow_mut();
    let action = step.action_taken();
    action.clone_into(&mut stage.action);
    stage.played.insert(action.to_owned());
    let scene = &mut stage.scene;
    match action {
      | "init" => *scene = Scene::new(),
      | "smallWrite" => scene.write(4),
      | "bigWrite" => scene.write(BIG),
      | "secondWrite" | "mutantSecondWrite" => scene.write(1),
      // The comparison lets the peer read.
      | "peerDrains" | "mutantHalfCloseLeaves" | "mutantPeerEndCuts" => {},
      | "resume" => scene.resume(),
      | "afterEnd" => {
        if scene.port.is_some() {
          scene.resume();
        }
      },
      | "peerSends" => scene.peer_sends(b"data"),
      | "peerEnds" => scene.peer_ends(),
      | "peerResets" => scene.peer_resets(),
      | "streamLeaves" | "mutantStreamLeavesTask" => drop(scene.port.take()),
      | "runtimeStops" | "mutantRuntimeStopIsSilent" => drop(scene.runtime.take()),
      | "halfClose" | "mutantHalfCloseEnds" | "mutantResetConfirms" => scene.close(TcpCloseCommand::ConfirmedClose),
      | "fullClose" | "mutantCloseLosesWrite" => scene.close(TcpCloseCommand::Close),
      | "abort" | "mutantAbortEnds" => scene.close(TcpCloseCommand::Abort),
      | other => return Err(io::Error::other(format!("unknown action {other}")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let stage = self.0.borrow();
    Ok(Observation { outside: outside(&stage.scene), stage: Some(Rc::clone(&self.0)) })
  }
}

impl State<ConnectionDriver> for Observation {
  fn from_driver(driver: &ConnectionDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Driver for ConnectionDriver {
  type State = Observation;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

fn stage() -> Rc<RefCell<Stage>> {
  let (scene, played) = (Scene::new(), BTreeSet::new());
  Rc::new(RefCell::new(Stage { scene, action: String::new(), played, mismatch: None }))
}

/// Plays walks of the action `step`, and returns the outcome with the stage they ended on.
fn play(step: &str, max_samples: usize) -> (QuintResult, Rc<RefCell<Stage>>) {
  let stage = stage();
  let driver = ConnectionDriver(Rc::clone(&stage));
  let config = Config {
    test_name: step.to_string(),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MAIN.to_string()),
      init: Some("init".to_string()),
      step: Some(step.to_string()),
      seed: "0x3310".to_string(),
      max_steps: Some(8),
      max_samples: Some(max_samples),
    },
  };
  let outcome = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  };
  (outcome, stage)
}

fn mutant(step: &str) -> Mismatch {
  let (outcome, stage) = play(step, 60);
  let mismatch = stage.borrow_mut().mismatch.take();
  mismatch.unwrap_or_else(|| panic!("{step} did not reach a divergence: {outcome:?}"))
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_connection_matches_the_model() {
  for (step, unplayed) in [("step", &[][..]), ("leaveStep", &["smallWrite", "secondWrite", "abort"])] {
    let (outcome, stage) = play(step, 200);
    let stage = stage.borrow();
    assert_eq!(stage.mismatch, None, "{step}");
    outcome.expect(step);
    let missing: Vec<_> = ACTIONS.into_iter().filter(|action| !stage.played.contains(*action)).collect();
    assert_eq!(missing, unplayed, "{step} plays every other action");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_connection_rejects_each_mutant() {
  let second = mutant("mutantSecondWriteStep");
  assert_eq!((&second.action[..], second.field), ("mutantSecondWrite", "refused"), "{second:?}");
  let lost = mutant("mutantCloseLosesWriteStep");
  assert_eq!((&lost.action[..], lost.field), ("mutantCloseLosesWrite", "report"), "{lost:?}");
  assert_eq!(lost.expected, "Closed", "the write in flight still holds the close back: {lost:?}");
  let cut = mutant("mutantAbortEndsStep");
  assert_eq!((&cut.action[..], cut.field), ("mutantAbortEnds", "peer"), "{cut:?}");
  assert_eq!((&cut.expected[..], &cut.actual[..]), ("Ended", "Reset"), "{cut:?}");
  let half = mutant("mutantHalfCloseEndsStep");
  assert_eq!((&half.action[..], half.field), ("mutantHalfCloseEnds", "report"), "{half:?}");
  assert_eq!((&half.expected[..], &half.actual[..]), ("ConfirmedClosed", "Nothing"), "{half:?}");
  let left = mutant("mutantHalfCloseLeavesStep");
  assert_eq!((&left.action[..], left.field), ("mutantHalfCloseLeaves", "task"), "{left:?}");
  assert_eq!((&left.expected[..], &left.actual[..]), ("Ended", "Serving"), "{left:?}");
  let reset = mutant("mutantPeerEndCutsStep");
  assert_eq!((&reset.action[..], reset.field), ("mutantPeerEndCuts", "task"), "{reset:?}");
  assert_eq!((&reset.expected[..], &reset.actual[..]), ("Ended", "Serving"), "{reset:?}");
  let leaked = mutant("mutantStreamLeavesTaskStep");
  assert_eq!((&leaked.action[..], leaked.field), ("mutantStreamLeavesTask", "task"), "{leaked:?}");
  assert_eq!((&leaked.expected[..], &leaked.actual[..]), ("Serving", "Ended"), "{leaked:?}");
  let silent = mutant("mutantRuntimeStopIsSilentStep");
  assert_eq!((&silent.action[..], silent.field), ("mutantRuntimeStopIsSilent", "report"), "{silent:?}");
  assert_eq!(silent.actual, "ErrorClosed", "{silent:?}");
  let confirmed = mutant("mutantResetConfirmsStep");
  assert_eq!((&confirmed.action[..], confirmed.field), ("mutantResetConfirms", "report"), "{confirmed:?}");
  assert_eq!((&confirmed.expected[..], &confirmed.actual[..]), ("ConfirmedClosed", "Nothing"), "{confirmed:?}");
}
