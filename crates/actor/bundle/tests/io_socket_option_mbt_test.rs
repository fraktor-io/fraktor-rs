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

//! Replay socket buffer construction and both ordered hook sequences against the port.

mod support {
  mod replay_trail;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
}

use std::cell::RefCell;
use std::io;
use std::rc::Rc;

use fraktor_actor_port::io::options::{
  InetSocketOption, OptionPhase, SocketBufferSize, SocketOption, SocketOptions, TcpSocketOption,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Driver, Result as QuintResult, State, Step};
use serde::Deserialize;

use support::{differences_after, Compared, Differences, Fields, Trail};

const MODEL: &str = "io_socket_option_contract";
const SPEC: &str = "../domain/specs/interface/io_socket_option_contract.qnt";

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Setting {
  ReceiveBufferSize,
  ReuseAddress,
  ReusePort,
  SendBufferSize,
  TrafficClass,
  KeepAlive,
  OobInline,
  TcpNoDelay,
}

impl Setting {
  fn option(self, size: Option<SocketBufferSize>) -> Option<SocketOption> {
    Some(match self {
      | Self::ReceiveBufferSize => InetSocketOption::ReceiveBufferSize(size?).into(),
      | Self::ReuseAddress => InetSocketOption::ReuseAddress(false).into(),
      | Self::ReusePort => InetSocketOption::ReusePort(true).into(),
      | Self::SendBufferSize => InetSocketOption::SendBufferSize(size?).into(),
      | Self::TrafficClass => InetSocketOption::TrafficClass(255).into(),
      | Self::KeepAlive => TcpSocketOption::KeepAlive(true).into(),
      | Self::OobInline => TcpSocketOption::OobInline(true).into(),
      | Self::TcpNoDelay => TcpSocketOption::TcpNoDelay(false).into(),
    })
  }
}

#[derive(Debug, Deserialize)]
struct Observed {
  state: Hooks,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Hooks {
  bytes: i32,
  accepted: bool,
  before_bind: Vec<Setting>,
  after_connect: Vec<Setting>,
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("bytes", self.state.bytes.to_string()),
      ("accepted", self.state.accepted.to_string()),
      ("beforeBind", format!("{:?}", self.state.before_bind)),
      ("afterConnect", format!("{:?}", self.state.after_connect)),
    ]
  }
}

struct Request {
  trail: Rc<RefCell<Trail>>,
  settings: Vec<(Setting, SocketOption)>,
  bytes: i32,
  buffer: Option<SocketBufferSize>,
}

impl ReplayDriver for Request {
  type State = Compared<Observed>;

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    let (setting, bytes) = match action {
      | "init" => {
        self.settings.clear();
        (None, 0)
      },
      | "step" => {
        let pick = |name| step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("missing {name}")));
        (Some(Setting::deserialize(pick("setting")?.clone())?), i32::deserialize(pick("bytes")?.clone())?)
      },
      | "mutantLateReuse" => (Some(Setting::ReusePort), 1),
      | "mutantEarlyNoDelay" => (Some(Setting::TcpNoDelay), 1),
      | "mutantAcceptZero" => (Some(Setting::ReceiveBufferSize), 0),
      | other => return Err(io::Error::other(format!("unexpected action {other}")).into()),
    };
    self.bytes = bytes;
    self.buffer = SocketBufferSize::new(bytes);
    let Some(setting) = setting else { return Ok(()) };
    if let Some(option) = setting.option(self.buffer) {
      self.settings.push((setting, option));
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let options: SocketOptions = self.settings.iter().map(|(_, option)| *option).collect();
    let applied = |phase| {
      options
        .in_phase(phase)
        .map(|option| self.settings.iter().find(|(_, requested)| *requested == option).expect("requested option").0)
        .collect()
    };
    let state = Hooks {
      bytes: self.buffer.map_or(self.bytes, SocketBufferSize::bytes),
      accepted: self.buffer.is_some(),
      before_bind: applied(OptionPhase::BeforeBind),
      after_connect: applied(OptionPhase::AfterConnect),
    };
    Ok(Compared::observed(Observed { state }, &self.trail))
  }
}

impl State<Request> for Compared<Observed> {
  fn from_driver(driver: &Request) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Driver for Request {
  type State = Compared<Observed>;

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

fn replay(step: &str, mode: ReplayMode) -> (usize, Differences) {
  let trail = Rc::default();
  let driver = Request { trail: Rc::clone(&trail), settings: Vec::new(), bytes: 0, buffer: None };
  let (samples, steps) = if step == "step" { (12, 8) } else { (1, 1) };
  let config = Config {
    test_name: step.to_string(),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MODEL.to_string()),
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(samples),
      max_steps: Some(steps),
      seed: "0x1756".to_string(),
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
  let (steps, differences) = replay("step", mode);
  assert_eq!(steps, 12 * 9, "each request prefix including the empty one");
  assert_eq!(differences, Differences::new(), "buffer sizes and both ordered hook sequences match");
}

fn rejects_mutants(mode: ReplayMode) {
  let (_, zero) = replay("mutantAcceptZero", mode);
  assert_eq!(
    zero,
    differences_after(
      "mutantAcceptZero",
      &[("accepted", "true", "false"), ("beforeBind", "[ReceiveBufferSize]", "[]")]
    )
  );
  let (_, late) = replay("mutantLateReuse", mode);
  assert_eq!(
    late,
    differences_after("mutantLateReuse", &[("beforeBind", "[]", "[ReusePort]"), ("afterConnect", "[ReusePort]", "[]")])
  );
  let (_, early) = replay("mutantEarlyNoDelay", mode);
  assert_eq!(
    early,
    differences_after(
      "mutantEarlyNoDelay",
      &[("beforeBind", "[TcpNoDelay]", "[]"), ("afterConnect", "[]", "[TcpNoDelay]")]
    )
  );
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn io_socket_option_matches_quint_spec() {
  follows_model(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn io_socket_option_rejects_each_mutant() {
  rejects_mutants(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
fn io_socket_option_matches_cached_walks() {
  follows_model(ReplayMode::Cache);
}

#[test]
fn io_socket_option_rejects_cached_mutants() {
  rejects_mutants(ReplayMode::Cache);
}
