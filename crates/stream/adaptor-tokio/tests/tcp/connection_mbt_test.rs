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
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as QuintResult, State, Step,
};
use serde::Deserialize;

use crate::scene::{PeerView, Scene, BIG};

const SPEC: &str = "specs/boundary/tokio_tcp_connection_boundary.qnt";
const MAIN: &str = "tokio_tcp_connection_boundary";
const ACTIONS: [&str; 13] = [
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

struct Stage {
  scene: Scene,
  action: String,
  played: BTreeSet<String>,
  mismatch: Option<Mismatch>,
}

impl Stage {
  /// Lets the connection run until it looks like the specification, and keeps the first field that
  /// never does.
  fn compare(&mut self, expected: Seen, expected_peer: PeerView) -> bool {
    // A peer that read during a big write would let that write through, and macOS sometimes loses the
    // reset that follows one.
    let is_draining = self.action == "peerDrains";
    let is_same = self.scene.settle(|scene| {
      if is_draining || scene.acks == scene.accepted {
        scene.peer_reads();
      }
      // The acknowledgement comes once the system has the bytes, before the peer has read them all.
      let is_drained = !is_draining || scene.peer_received == scene.written;
      is_drained && seen(scene) == expected && scene.peer_view == expected_peer
    });
    if is_same {
      return true;
    }
    let (actual, actual_peer) = (seen(&self.scene), self.scene.peer_view);
    let fields = [
      ("refused", format!("{:?}", expected.refused), format!("{:?}", actual.refused)),
      ("accepted", format!("{:?}", expected.accepted), format!("{:?}", actual.accepted)),
      ("report", format!("{:?}", expected.report), format!("{:?}", actual.report)),
      ("acks", format!("{:?}", expected.acks), format!("{:?}", actual.acks)),
      ("received", format!("{:?}", expected.received), format!("{:?}", actual.received)),
      ("peer", format!("{expected_peer:?}"), format!("{actual_peer:?}")),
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
struct Observation {
  seen: Seen,
  peer: PeerView,
  #[serde(skip)]
  stage: Option<Rc<RefCell<Stage>>>,
}

impl fmt::Debug for Observation {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "{:?} {:?}", self.seen, self.peer)
  }
}

impl PartialEq for Observation {
  fn eq(&self, other: &Self) -> bool {
    let (expected, stage) = match (&self.stage, &other.stage) {
      | (None, Some(stage)) => (self, stage),
      | (Some(stage), None) => (other, stage),
      | _ => panic!("one side has to be the connection"),
    };
    stage.borrow_mut().compare(expected.seen, expected.peer)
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
      | "peerDrains" => {},
      | "resume" | "afterEnd" => scene.resume(),
      | "peerSends" => scene.peer_sends(b"data"),
      | "peerEnds" => scene.peer_ends(),
      | "peerResets" => scene.peer_resets(),
      | "halfClose" | "mutantHalfCloseEnds" => scene.close(TcpCloseCommand::ConfirmedClose),
      | "fullClose" | "mutantCloseLosesWrite" => scene.close(TcpCloseCommand::Close),
      | "abort" | "mutantAbortEnds" => scene.close(TcpCloseCommand::Abort),
      | other => return Err(io::Error::other(format!("unknown action {other}")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let stage = self.0.borrow();
    Ok(Observation { seen: seen(&stage.scene), peer: stage.scene.peer_view, stage: Some(Rc::clone(&self.0)) })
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

fn mutant(step: &str) -> Mismatch {
  let stage = stage();
  let driver = ConnectionDriver(Rc::clone(&stage));
  let outcome = run_test(
    driver,
    Config {
      test_name: step.to_string(),
      gen_config: RunConfig {
        spec: SPEC.to_string(),
        main: Some(MAIN.to_string()),
        init: Some("init".to_string()),
        step: Some(step.to_string()),
        seed: "0x3310".to_string(),
        max_steps: Some(8),
        max_samples: Some(60),
      },
    },
  );
  let mismatch = stage.borrow_mut().mismatch.take();
  mismatch.unwrap_or_else(|| panic!("{step} did not reach a divergence: {outcome:?}"))
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_connection_matches_the_model() {
  let stage = stage();
  let driver = ConnectionDriver(Rc::clone(&stage));
  let outcome = run_test(
    driver,
    Config {
      test_name: "step".to_string(),
      gen_config: RunConfig {
        spec: SPEC.to_string(),
        main: Some(MAIN.to_string()),
        init: Some("init".to_string()),
        step: Some("step".to_string()),
        seed: "0x3310".to_string(),
        max_steps: Some(8),
        max_samples: Some(200),
      },
    },
  );
  let stage = stage.borrow();
  assert_eq!(stage.mismatch, None);
  outcome.expect("replay");
  assert_eq!(stage.played, ACTIONS.map(str::to_owned).into(), "every action is played");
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
}
