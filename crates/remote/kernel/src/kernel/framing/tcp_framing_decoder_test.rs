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

//! The buffers of `TcpFramingDecoder`, and their replay against
//! `specs/impl/tcp_framing_buffers_impl.qnt` with `quint-connect` (#3165).
//!
//! The model counts bytes. The replay feeds a stream whose body bytes all differ, and
//! compares every emitted frame with its own part of that stream.

extern crate std;

use std::{
  cell::RefCell,
  collections::BTreeSet,
  fmt, format, io, mem,
  ops::Range,
  rc::Rc,
  string::{String, ToString},
  vec::Vec,
};

use fraktor_remote_kernel_domain::framing::{FrameLimits, StreamId, TcpMagic};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestConfig, RunConfig},
  Config, Driver, Result as ReplayResult, State, Step,
};
use serde::{Deserialize, Deserializer};

use crate::kernel::framing::{ChunkOutcome, FramingError, FramingPhase, TcpFramingDecoder};

const SAMPLES: usize = 60;
/// Three frames of 2, 1 and 3 bytes, and a frame header with a negative length.
const STREAM: [u8; 22] =
  [2, 0, 0, 0, 0xA1, 0xA2, 1, 0, 0, 0, 0xB1, 3, 0, 0, 0, 0xC1, 0xC2, 0xC3, 0xFF, 0xFF, 0xFF, 0xFF];
const BODIES: [Range<usize>; 3] = [4..6, 10..11, 15..18];

fn opened() -> TcpFramingDecoder {
  let mut decoder = TcpFramingDecoder::new(&[TcpMagic::DEFAULT], FrameLimits::DEFAULT);
  let header = TcpMagic::DEFAULT.connection_header(StreamId::Ordinary);
  assert_eq!(decoder.offer(&header), Ok(ChunkOutcome::Accepted));
  decoder
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Phase {
  Length,
  Body,
  Ready,
  Emitting,
  Closed,
  Failed,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Buffer {
  NoBuffer,
  Bytes(usize),
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Contract {
  delivered: usize,
}

/// What the model and the stage are compared by.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Seen {
  phase: Phase,
  body: Buffer,
  spare: Buffer,
  queued: usize,
  seen: Contract,
}

struct Stage {
  decoder: TcpFramingDecoder,
  offered: usize,
  delivered: usize,
}

impl Stage {
  fn new() -> Self {
    Self { decoder: opened(), offered: 0, delivered: 0 }
  }

  fn apply(&mut self, action: &str, step: &dyn StepView) -> ReplayResult {
    match action {
      | "offer" => self.offer(pick(step, "taken")?),
      | "mutantOfferDropsTheRest" => self.offer(pick(step, "dropped")?),
      | "offerIgnored" => {
        let waits = matches!(self.decoder.phase(), FramingPhase::Ready | FramingPhase::Emitting);
        let outcome = if waits { ChunkOutcome::Deferred } else { ChunkOutcome::Accepted };
        assert_eq!(self.decoder.offer(&[7]), Ok(outcome));
      },
      | "emit" => {
        let frame = self.decoder.poll_frame().expect("a known stream").expect("a complete frame");
        assert_eq!(frame.bytes, &STREAM[BODIES[self.delivered].clone()], "frame {}", self.delivered);
        self.delivered += 1;
      },
      | "consume" | "mutantConsumeKeepsBytes" => self.consume(),
      | "consumeLent" => {
        let lent = self.decoder.lend_body();
        assert_eq!(lent, &STREAM[BODIES[self.delivered - 1].clone()], "the lent bytes are the emitted ones");
        if pick(step, "returned")? {
          self.decoder.return_body(lent);
        }
        self.consume();
      },
      | "endInput" | "mutantEndKeepsPartialFrame" => {
        let ended = self.decoder.end_of_input();
        self.assert_failure(ended, FramingError::Truncated);
      },
      | "cancel" => self.decoder.cancel(),
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn offer(&mut self, size: usize) {
    let end = self.offered + size;
    let outcome = self.decoder.offer(&STREAM[self.offered..end]);
    self.offered = end;
    assert_eq!(outcome.is_err(), self.decoder.phase() == FramingPhase::Failed, "{outcome:?}");
  }

  fn consume(&mut self) {
    let consumed = self.decoder.consume_frame();
    assert_eq!(consumed.is_err(), self.decoder.phase() == FramingPhase::Failed, "{consumed:?}");
  }

  fn assert_failure(&self, outcome: Result<(), FramingError>, error: FramingError) {
    let expected = if self.decoder.phase() == FramingPhase::Failed { Err(error) } else { Ok(()) };
    assert_eq!(outcome, expected);
  }

  fn seen(&self) -> Seen {
    let decoder = &self.decoder;
    // A buffer without capacity is none.
    let spare = if decoder.spare.capacity() == 0 { Buffer::NoBuffer } else { Buffer::Bytes(decoder.spare.len()) };
    let phase = match decoder.phase() {
      | FramingPhase::Length => Phase::Length,
      | FramingPhase::Body => Phase::Body,
      | FramingPhase::Ready => Phase::Ready,
      | FramingPhase::Emitting => Phase::Emitting,
      | FramingPhase::Closed => Phase::Closed,
      | FramingPhase::Failed => Phase::Failed,
      | other @ (FramingPhase::Magic | FramingPhase::StreamId) => panic!("the header has been read: {other:?}"),
    };
    if matches!(phase, Phase::Closed | Phase::Failed) {
      assert_eq!(decoder.queued.capacity(), 0, "a stage that has ended holds no input");
    }
    Seen {
      phase,
      body: decoder.body.as_ref().map_or(Buffer::NoBuffer, |body| Buffer::Bytes(body.len())),
      spare,
      queued: decoder.queued.len() - decoder.queued_read,
      seen: Contract { delivered: self.delivered },
    }
  }
}

fn pick<T: for<'de> Deserialize<'de>>(step: &dyn StepView, name: &str) -> ReplayResult<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("missing nondet pick `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

/// The first state of a walk in which the model and the stage differ.
#[derive(Clone, Debug)]
struct Divergence {
  action: String,
  model: Seen,
  stage: Seen,
}

/// The walks of one replay, each compared with a stage of its own up to its first divergence.
#[derive(Default)]
struct Walks {
  current: Option<Stage>,
  started: usize,
  action: String,
  compared: BTreeSet<String>,
  divergences: Vec<Divergence>,
}

impl Walks {
  fn apply(&mut self, step: &dyn StepView) -> ReplayResult {
    self.action = step.action_taken().to_string();
    if self.action == "init" {
      self.started += 1;
      self.current = Some(Stage::new());
      return Ok(());
    }
    self.current.as_mut().map_or(Ok(()), |stage| stage.apply(&self.action, step))
  }

  fn compare(&mut self, model: &Seen) {
    let Some(stage) = self.current.as_ref().map(Stage::seen) else { return };
    self.compared.insert(self.action.clone());
    if stage != *model {
      self.current = None;
      self.divergences.push(Divergence { action: mem::take(&mut self.action), model: model.clone(), stage });
    }
  }
}

struct StageDriver(Rc<RefCell<Walks>>);

/// The state of the model, or the walks that compare themselves with it.
enum Compared {
  Model(Seen),
  Walks(Rc<RefCell<Walks>>),
}

impl fmt::Debug for Compared {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Model(model) => model.fmt(f),
      | Self::Walks(walks) => walks.borrow().divergences.fmt(f),
    }
  }
}

impl<'de> Deserialize<'de> for Compared {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    #[derive(Deserialize)]
    struct Vars {
      state: Seen,
    }
    Vars::deserialize(deserializer).map(|vars| Self::Model(vars.state))
  }
}

impl PartialEq for Compared {
  /// Notes a divergence and lets the replay go on with the next walk.
  fn eq(&self, other: &Self) -> bool {
    match (self, other) {
      | (Self::Model(model), Self::Walks(walks)) | (Self::Walks(walks), Self::Model(model)) => {
        walks.borrow_mut().compare(model);
        true
      },
      | _ => false,
    }
  }
}

impl State<StageDriver> for Compared {
  fn from_driver(driver: &StageDriver) -> ReplayResult<Self> {
    Ok(Self::Walks(Rc::clone(&driver.0)))
  }
}

impl ReplayDriver for StageDriver {
  type State = Compared;

  fn config() -> ReplayConfig {
    ReplayConfig::from(Config::default())
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    self.0.borrow_mut().apply(step)
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for StageDriver {
  type State = Compared;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

fn replay(step: &str) -> Walks {
  let walks = Rc::new(RefCell::new(Walks::default()));
  let config = TestConfig {
    test_name: step.to_string(),
    gen_config: RunConfig {
      spec: "specs/impl/tcp_framing_buffers_impl.qnt".to_string(),
      main: Some("tcp_framing_buffers_impl".to_string()),
      init: Some("init".to_string()),
      step: Some(step.to_string()),
      max_samples: Some(SAMPLES),
      max_steps: Some(20),
      seed: "0x3165".to_string(),
    },
  };
  let driver = StageDriver(Rc::clone(&walks));
  if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let walks = walks.take();
  assert_eq!(walks.started, SAMPLES, "{step}: every walk is replayed");
  walks
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn framing_buffers_match_quint_spec() {
  let walks = replay("step");
  assert!(walks.divergences.is_empty(), "the stage left the model: {:#?}", walks.divergences);
  let actions: Vec<_> = walks.compared.iter().map(String::as_str).collect();
  assert_eq!(actions, ["cancel", "consume", "consumeLent", "emit", "endInput", "init", "offer", "offerIgnored"]);
}

/// Each broken stage differs at the broken step itself, in the buffer that the step leaves wrong.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn framing_buffers_reject_each_mutant() {
  let broken_at = |step: &str, action: &str| {
    let walks = replay(step);
    assert!(!walks.divergences.is_empty(), "{step}: no walk takes the broken step");
    for divergence in &walks.divergences {
      assert_eq!(divergence.action, action, "{step}: {divergence:?}");
    }
    walks.divergences
  };

  for Divergence { model, stage, .. } in broken_at("mutantStepConsumeKeepsBytes", "mutantConsumeKeepsBytes") {
    // The bytes of the last frame are still in the spare buffer, or in front of the next frame.
    assert_eq!((&model.phase, model.queued), (&stage.phase, stage.queued));
    match (&model.body, &stage.body) {
      | (Buffer::Bytes(kept), Buffer::Bytes(own)) => assert!(kept > own, "`body`: {model:?}, {stage:?}"),
      | _ => {
        assert_eq!(stage.spare, Buffer::Bytes(0));
        assert!(matches!(model.spare, Buffer::Bytes(1..)), "`spare`: {model:?}");
      },
    }
  }
  for Divergence { model, stage, .. } in broken_at("mutantStepEndKeepsPartialFrame", "mutantEndKeepsPartialFrame") {
    assert!(matches!(model.body, Buffer::Bytes(_)), "{model:?}");
    assert_eq!(stage, Seen { body: Buffer::NoBuffer, ..model }, "only `body` differs");
  }
  for Divergence { model, stage, .. } in broken_at("mutantStepOfferDropsTheRest", "mutantOfferDropsTheRest") {
    assert_eq!(model.queued, 0);
    assert!(stage.queued > 0, "`queued`: {stage:?}");
    assert_eq!(stage, Seen { queued: stage.queued, ..model }, "only `queued` differs");
  }
}

/// `TcpFramingSpec.scala:97-111`: the split of the input into chunks does not show in the frames.
#[test]
fn every_split_of_the_input_yields_the_same_frames() {
  let input = &STREAM[..18];
  for size in 1..=input.len() {
    let mut decoder = opened();
    let mut frames = Vec::new();
    for chunk in input.chunks(size) {
      assert_eq!(decoder.offer(chunk), Ok(ChunkOutcome::Accepted));
      while let Some(frame) = decoder.poll_frame().expect("a known stream") {
        frames.push(frame.bytes.to_vec());
        decoder.consume_frame().expect("a valid stream");
      }
    }
    assert_eq!(frames, BODIES.map(|body| STREAM[body].to_vec()), "chunks of {size}");
  }
}

#[test]
fn a_frame_is_read_into_the_buffer_of_the_last_one() {
  let mut decoder = opened();
  let mut buffers = Vec::new();
  for _ in 0..3 {
    assert_eq!(decoder.offer(&STREAM[..6]), Ok(ChunkOutcome::Accepted));
    let frame = decoder.poll_frame().expect("a known stream").expect("a complete frame");
    assert_eq!(frame.bytes, [0xA1, 0xA2]);
    buffers.push(frame.bytes.as_ptr());
    let lent = decoder.lend_body();
    decoder.return_body(lent);
    decoder.consume_frame().expect("a valid stream");
  }
  assert_eq!(buffers, [buffers[0]; 3]);
}

#[test]
fn the_buffer_of_a_frame_never_exceeds_its_declared_length() {
  let mut decoder = opened();
  decoder.offer(&1000_u32.to_le_bytes()).expect("a valid length");
  assert_eq!(decoder.body.as_ref().map(Vec::capacity), Some(0), "the declared length alone allocates nothing");
  let mut capacities = Vec::new();
  for chunk in [7; 1000].chunks(300) {
    decoder.offer(chunk).expect("a part of the body");
    capacities.extend(decoder.body.as_ref().map(Vec::capacity));
  }
  assert_eq!(capacities, [300, 600, 1000, 1000], "the buffer doubles up to the frame");
  assert_eq!(decoder.phase(), FramingPhase::Ready);
}
