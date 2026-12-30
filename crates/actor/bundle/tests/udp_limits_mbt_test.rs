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

//! Replays the settings of UDP, the reads of its batches and the cut of a datagram against the kernel settings.

mod support {
  mod replay_trail;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
}

use std::cell::RefCell;
use std::io;
use std::rc::Rc;

use fraktor_actor_kernel::kernel::io::udp::{UdpSettings, UdpSettingsConfig};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Driver, Result as QuintResult, State, Step};
use serde::Deserialize;

use support::{differences_after, Compared, Differences, Fields, Trail};

const MODEL: &str = "udp_limits_contract";
const SPEC: &str = "../domain/specs/interface/udp_limits_contract.qnt";

#[derive(Clone, Copy, Debug, PartialEq, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Channels {
  Unlimited,
  AtMost(i32),
}

impl Channels {
  fn limit(self) -> Option<i32> {
    match self {
      | Self::Unlimited => None,
      | Self::AtMost(channels) => Some(channels),
    }
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Setting {
  MaxChannels,
  AssociationRetries,
  NrOfSelectors,
  DirectBufferSize,
  DirectBufferPoolLimit,
}

impl Setting {
  fn of_key(key: &str) -> Self {
    match key {
      | "max-channels" => Self::MaxChannels,
      | "selector-association-retries" => Self::AssociationRetries,
      | "nr-of-selectors" => Self::NrOfSelectors,
      | "direct-buffer-size" => Self::DirectBufferSize,
      | "direct-buffer-pool-limit" => Self::DirectBufferPoolLimit,
      | other => panic!("the model has no setting {other}"),
    }
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Verdict {
  Refused(Setting),
  Accepted(Channels),
}

#[derive(Clone, Copy, Debug, PartialEq, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Socket {
  Listener,
  Connection,
}

#[derive(Clone, Copy, Debug, PartialEq, Deserialize)]
struct Reads {
  socket: Socket,
}

#[derive(Clone, Copy, Debug, PartialEq, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Batch {
  Idle,
  Reading(Reads),
  UsedUp(Socket),
  Drained(Socket),
}

#[derive(Clone, Copy, Debug, PartialEq, Deserialize)]
#[serde(tag = "tag", content = "value")]
#[expect(clippy::enum_variant_names, reason = "these are the names of the model, whose variants share one namespace")]
enum Change {
  SetMaxChannels(Channels),
  SetAssociationRetries(i32),
  SetNrOfSelectors(i32),
  SetDirectBufferSize(u64),
  SetDirectBufferPoolLimit(i32),
  SetReceiveThroughput(i32),
}

#[derive(Debug, Deserialize)]
struct Observed {
  state: Extension,
}

#[derive(Clone, Copy, Debug, PartialEq, Deserialize)]
struct Extension {
  verdict: Verdict,
  batch: Batch,
  received: u32,
  datagram: usize,
  carried: usize,
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("verdict", format!("{:?}", self.state.verdict)),
      ("batch", format!("{:?}", self.state.batch)),
      ("received", self.state.received.to_string()),
      ("datagram", self.state.datagram.to_string()),
      ("carried", self.state.carried.to_string()),
    ]
  }
}

/// A UDP extension without its actors: its settings, one batch, and one datagram.
struct Extensions {
  trail: Rc<RefCell<Trail>>,
  config: UdpSettingsConfig,
  /// Whether the batch reads again after a datagram.
  read_again: Box<dyn FnMut() -> bool>,
  state: Extension,
}

impl Extensions {
  fn new(trail: Rc<RefCell<Trail>>) -> Self {
    let config = UdpSettingsConfig::default();
    let state = Self::loaded(&config);
    Self { trail, config, read_again: Box::new(|| false), state }
  }

  /// What the kernel says to `config`.
  fn loaded(config: &UdpSettingsConfig) -> Extension {
    let verdict = match UdpSettings::try_from(config.clone()) {
      | Ok(settings) => Verdict::Accepted(match settings.limits().max_channels_per_selector() {
        | Some(channels) => Channels::AtMost(i32::try_from(channels).expect("a share is not above the whole")),
        | None => Channels::Unlimited,
      }),
      | Err(error) => Verdict::Refused(Setting::of_key(error.key())),
    };
    Extension { verdict, batch: Batch::Idle, received: 0, datagram: 0, carried: 0 }
  }

  fn load(&mut self, change: impl FnOnce(&mut UdpSettingsConfig)) {
    change(&mut self.config);
    self.state = Self::loaded(&self.config);
  }

  fn settings(&self) -> Result<UdpSettings, io::Error> {
    UdpSettings::try_from(self.config.clone()).map_err(io::Error::other)
  }

  fn begin(&mut self, socket: Socket) -> Result<(), io::Error> {
    let limits = self.settings()?.limits();
    let mut budget = match socket {
      | Socket::Listener => limits.listener_budget(),
      | Socket::Connection => limits.connection_budget(),
    };
    self.read_again = Box::new(move || budget.read_again());
    self.state = Extension { batch: Batch::Reading(Reads { socket }), received: 0, ..self.state };
    Ok(())
  }

  fn socket(&self) -> Result<Socket, io::Error> {
    match self.state.batch {
      | Batch::Reading(reads) => Ok(reads.socket),
      | other => Err(io::Error::other(format!("the kernel does not read: {other:?}"))),
    }
  }

  fn read(&mut self) -> Result<(), io::Error> {
    let socket = self.socket()?;
    self.state.received += 1;
    if !(self.read_again)() {
      self.state.batch = Batch::UsedUp(socket);
    }
    Ok(())
  }

  fn carry(&mut self, datagram: usize) -> Result<(), io::Error> {
    let carried = self.settings()?.limits().direct_buffer().carried(datagram);
    self.state = Extension { datagram, carried, ..self.state };
    Ok(())
  }
}

impl ReplayDriver for Extensions {
  type State = Compared<Observed>;

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    let pick = |name| step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("missing {name}")));
    match action {
      | "init" => self.load(|config| *config = UdpSettingsConfig::default()),
      | "configure" => {
        let change = Change::deserialize(pick("change")?.clone())?;
        self.load(|config| match change {
          | Change::SetMaxChannels(channels) => config.limits.max_channels = channels.limit(),
          | Change::SetAssociationRetries(retries) => config.limits.selector_association_retries = retries,
          | Change::SetNrOfSelectors(selectors) => config.limits.nr_of_selectors = selectors,
          | Change::SetDirectBufferSize(bytes) => config.limits.direct_buffer_size = bytes,
          | Change::SetDirectBufferPoolLimit(buffers) => config.limits.direct_buffer_pool_limit = buffers,
          | Change::SetReceiveThroughput(datagrams) => config.limits.receive_throughput = datagrams,
        });
      },
      | "startListener" => self.begin(Socket::Listener)?,
      | "startConnection" => self.begin(Socket::Connection)?,
      | "readDatagram" | "stopEarly" | "stopByCount" => self.read()?,
      | "readNothing" => self.state.batch = Batch::Drained(self.socket()?),
      | "carry" => self.carry(usize::deserialize(pick("bytes")?.clone())?)?,
      | "mutantAcceptLargestInt" => self.load(|config| config.limits.direct_buffer_size = 2_147_483_647),
      | "mutantShareNothing" => self.load(|config| config.limits.nr_of_selectors = i32::MAX),
      | "mutantCarryWhole" => self.carry(131_073)?,
      | other => return Err(io::Error::other(format!("unexpected action {other}")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(Compared::observed(Observed { state: self.state }, &self.trail))
  }
}

impl State<Extensions> for Compared<Observed> {
  fn from_driver(driver: &Extensions) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Driver for Extensions {
  type State = Compared<Observed>;

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

fn replay(step: &str, mode: ReplayMode) -> (usize, Differences) {
  let trail = Rc::default();
  let driver = Extensions::new(Rc::clone(&trail));
  let (samples, steps) = match step {
    | "step" => (40, 12),
    | "batchStep" => (12, 12),
    | "mutantStepListenerStopsEarly" | "mutantStepConnectionStops" => (1, 5),
    | _ => (1, 1),
  };
  let config = Config {
    test_name: step.to_string(),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MODEL.to_string()),
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(samples),
      max_steps: Some(steps),
      seed: "0x63".to_string(),
    },
  };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let outcome = trail.borrow().outcome();
  outcome
}

fn follows_model(mode: ReplayMode) {
  assert_eq!(replay("step", mode), (40 * 13, Differences::new()), "the settings, the batches and the cut match");
  assert_eq!(replay("batchStep", mode), (12 * 13, Differences::new()), "the batches of the reference match");
}

fn rejects_mutants(mode: ReplayMode) {
  let after = |step, action, found| assert_eq!(replay(step, mode).1, differences_after(action, found), "{step}");
  after(
    "mutantAcceptLargestInt",
    "mutantAcceptLargestInt",
    &[("verdict", "Accepted(AtMost(4096))", "Refused(DirectBufferSize)")],
  );
  after("mutantShareNothing", "mutantShareNothing", &[("verdict", "Accepted(AtMost(0))", "Accepted(AtMost(1))")]);
  after("mutantCarryWhole", "mutantCarryWhole", &[("carried", "131073", "131072")]);
  after(
    "mutantStepListenerStopsEarly",
    "stopEarly",
    &[("batch", "UsedUp(Listener)", "Reading(Reads { socket: Listener })")],
  );
  after(
    "mutantStepConnectionStops",
    "stopByCount",
    &[("batch", "UsedUp(Connection)", "Reading(Reads { socket: Connection })")],
  );
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn udp_limits_match_quint_spec() {
  follows_model(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn udp_limits_reject_each_mutant() {
  rejects_mutants(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
fn udp_limits_match_cached_walks() {
  follows_model(ReplayMode::Cache);
}

#[test]
fn udp_limits_reject_cached_mutants() {
  rejects_mutants(ReplayMode::Cache);
}
