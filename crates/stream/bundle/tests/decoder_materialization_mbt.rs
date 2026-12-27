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

//! Replays `decoder_materialization_contract.qnt` on the decoders of `Compression` (#3040).
//!
//! Each walk has an actor system and a materializer of its own. A materialization runs a source, the
//! decoder, and a sink through `Source::run_with`, and the streams that run are those that the stream
//! supervisor still has.

extern crate fraktor_actor;

#[expect(dead_code, reason = "the materializer module has more helpers, which the integration tests use")]
mod support {
  mod decoder_flow;
  mod running_streams;
  mod supervised_materializer;

  pub(super) use decoder_flow::DecoderFlow;
  pub(super) use running_streams::running_streams;
  pub(super) use supervised_materializer::started_system;
}

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  io, mem,
  rc::Rc,
  result,
  sync::Arc,
};

use fraktor_actor_kernel::kernel::{actor::actor_system::ActorSystem, bytes::byte_string::ByteString};
use fraktor_stream::dsl::Compression;
use fraktor_stream_kernel::kernel::{
  dsl::Source, io::IllegalArgumentError, materializer::StreamMaterializer, operators::FlowStage, traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::{TestSink, TestSubscriber};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Deserializer};
use support::{running_streams, started_system, DecoderFlow};

const SPEC: &str = "../kernel/specs/interface/decoder_materialization_contract.qnt";
const SAMPLES: usize = 100;
const STEPS: usize = 12;
const SEED: &str = "0x3040";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Outcome {
  #[default]
  NotMaterialized,
  Started,
  InitializationFailed,
}

/// What the caller and the materializer show. The spec also has the limit, which is an input.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
struct Shown {
  built: bool,
  outcome: Outcome,
  running: usize,
}

impl Shown {
  /// Names each field that differs, with the value of the spec and the one of the implementation.
  fn differences(&self, seen: &Self) -> Vec<String> {
    let fields = [
      ("built", format!("{:?}", self.built), format!("{:?}", seen.built)),
      ("outcome", format!("{:?}", self.outcome), format!("{:?}", seen.outcome)),
      ("running", self.running.to_string(), seen.running.to_string()),
    ];
    let differs = fields.into_iter().filter(|(_, expected, actual)| expected != actual);
    differs.map(|(field, expected, actual)| format!("{field}: expected {expected}, got {actual}")).collect()
  }
}

/// A caller of the decoders with an actor system of its own.
struct Caller {
  system: ActorSystem,
  materializer: StreamMaterializer,
  decoded: Option<Source<ByteString, NotUsed>>,
  outcome: Outcome,
  consumers: Vec<Arc<TestSubscriber<ByteString>>>,
  running: usize,
}

impl Caller {
  fn new() -> Self {
    let (system, materializer) = started_system("DecoderMaterializationReplay");
    Self { system, materializer, decoded: None, outcome: Outcome::NotMaterialized, consumers: Vec::new(), running: 0 }
  }

  fn build(&mut self, decoder: Arc<dyn FlowStage<Mat = NotUsed>>) {
    self.decoded = Some(Source::from_vec(vec![ByteString::empty()]).via_stage(DecoderFlow::new(decoder)));
    self.outcome = Outcome::NotMaterialized;
  }

  fn materialize(&mut self) {
    let decoded = self.decoded.as_ref().expect("a walk builds the flow first");
    match decoded.run_with(&TestSink::probe(), &self.materializer) {
      | Ok(consumer) => {
        self.consumers.push(consumer);
        self.outcome = Outcome::Started;
      },
      | Err(error) if error.downcast_ref::<IllegalArgumentError>().is_some() => {
        self.outcome = Outcome::InitializationFailed;
      },
      | Err(error) => panic!("the spec has no such failure: {error:?}"),
    }
  }

  fn cancel_all(&mut self) {
    for consumer in mem::take(&mut self.consumers) {
      consumer.cancel();
    }
  }

  /// Performs `action`. A broken action does what the rule that it breaks is about.
  fn perform(&mut self, action: &str, limit: Option<i32>) -> Result {
    let limit = || limit.ok_or_else(|| io::Error::other(format!("`{action}` picks a limit")));
    match action {
      | "init" => {},
      | "buildGzipDecompress" => self.build(Compression::gzip_decompress(limit()?)),
      | "buildInflate" => self.build(Compression::inflate(limit()?)),
      | "buildInflateNowrap" => self.build(Compression::inflate_with_nowrap(limit()?, true)),
      | "materialize"
      | "failInitialization"
      | "mutantAcceptNegativeLimit"
      | "mutantFailureLeavesStream"
      | "mutantRefuseZeroLimit" => self.materialize(),
      | "cancelAll" => self.cancel_all(),
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    self.running = running_streams(&mut self.system, &self.materializer);
    Ok(())
  }

  fn shown(&self) -> Shown {
    Shown { built: self.decoded.is_some(), outcome: self.outcome, running: self.running }
  }
}

impl Drop for Caller {
  fn drop(&mut self) {
    self.materializer.shutdown();
    self.system.terminate();
    self.system.run_until_idle();
  }
}

/// What the walks of one replay did. A walk ends at its first divergence.
#[derive(Debug, Default)]
struct Walks {
  actions: BTreeSet<String>,
  /// The action and the differing values of each first divergence, with the steps where it occurred.
  divergences: BTreeMap<(String, Vec<String>), BTreeSet<usize>>,
  action: String,
  step: usize,
  diverged: bool,
}

type SharedWalks = Rc<RefCell<Walks>>;

struct Replay {
  caller: Option<Caller>,
  walks: SharedWalks,
}

/// The state after a step. The side of the implementation has the record of the walks.
#[derive(Debug)]
struct Compared {
  shown: Shown,
  walks: Option<SharedWalks>,
}

impl<'de> Deserialize<'de> for Compared {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    #[derive(Deserialize)]
    struct Variables {
      state: Shown,
    }
    Variables::deserialize(deserializer).map(|variables| Self { shown: variables.state, walks: None })
  }
}

impl PartialEq for Compared {
  /// Records a difference and reports agreement, so that the runner goes on with the next walk.
  fn eq(&self, other: &Self) -> bool {
    let (expected, seen) = if self.walks.is_none() { (self, other) } else { (other, self) };
    let mut walks = seen.walks.as_ref().expect("one side is the implementation").borrow_mut();
    let differences = expected.shown.differences(&seen.shown);
    if !walks.diverged && !differences.is_empty() {
      walks.diverged = true;
      let (action, step) = (walks.action.clone(), walks.step);
      walks.divergences.entry((action, differences)).or_default().insert(step);
    }
    true
  }
}

impl ReplayDriver for Replay {
  type State = Compared;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    let mut walks = self.walks.borrow_mut();
    if action == "init" {
      (walks.step, walks.diverged) = (0, false);
      self.caller = Some(Caller::new());
    } else {
      walks.step += 1;
    }
    if walks.diverged {
      return Ok(());
    }
    walks.actions.insert(action.to_owned());
    action.clone_into(&mut walks.action);
    drop(walks);
    let limit = step.nondet_pick("limit").map(|limit| i32::deserialize(limit.clone())).transpose()?;
    self.caller.as_mut().ok_or_else(|| io::Error::other("a walk starts with `init`"))?.perform(action, limit)
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for Replay {
  type State = Compared;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<Replay> for Compared {
  fn from_driver(replay: &Replay) -> Result<Self> {
    let shown = replay.caller.as_ref().map(Caller::shown).unwrap_or_default();
    Ok(Self { shown, walks: Some(replay.walks.clone()) })
  }
}

/// Replays the walks that take the steps of the action `step` of the spec.
fn replay(step: &str) -> Walks {
  let walks = SharedWalks::default();
  let driver = Replay { caller: None, walks: walks.clone() };
  let config = Config {
    test_name: format!("decoder_materialization_contract {step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: None,
      init: None,
      step: Some(step.to_owned()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: SEED.to_owned(),
    },
  };
  let outcome = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  };
  let walks = walks.take();
  if let Err(error) = outcome {
    panic!("the replay stopped at step {} `{}`: {error:#}", walks.step, walks.action);
  }
  walks
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn decoder_materialization_matches_quint_spec() {
  let walks = replay("step");
  assert!(walks.divergences.is_empty(), "the decoders diverge at {:?}", walks.divergences);
  let expected = [
    "init",
    "buildGzipDecompress",
    "buildInflate",
    "buildInflateNowrap",
    "materialize",
    "failInitialization",
    "cancelAll",
  ];
  assert_eq!(walks.actions, expected.map(str::to_owned).into(), "the walks take every action");
}

/// Each broken rule must part from the decoders at its own action, and only in the values that it breaks.
/// The shortest such walk makes the flow in step 1 and takes the broken action in step 2.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn decoder_materialization_rejects_each_mutant() {
  for (mutant, differences) in [
    // The decoder refuses the negative limit, and no stream runs.
    (
      "mutantAcceptNegativeLimit",
      ["outcome: expected Started, got InitializationFailed", "running: expected 1, got 0"].as_slice(),
    ),
    ("mutantFailureLeavesStream", &["running: expected 1, got 0"]),
    // The decoder accepts the limit zero.
    ("mutantRefuseZeroLimit", &["outcome: expected InitializationFailed, got Started", "running: expected 0, got 1"]),
  ] {
    let walks = replay(&format!("{mutant}Step"));
    let place = (mutant.to_owned(), differences.iter().map(ToString::to_string).collect());
    let places: Vec<_> = walks.divergences.keys().collect();
    assert_eq!(places, [&place], "`{mutant}` must diverge at its own action in these values alone");
    assert_eq!(walks.divergences[&place].first(), Some(&2), "`{mutant}` must first diverge at step 2");
  }
}
