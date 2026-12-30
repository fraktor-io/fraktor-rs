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

//! Compare both ordered hook sequences returned by the port with each request prefix in Quint.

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
  fn option(self) -> SocketOption {
    let size = SocketBufferSize::new(4096).expect("positive size");
    match self {
      | Self::ReceiveBufferSize => InetSocketOption::ReceiveBufferSize(size).into(),
      | Self::ReuseAddress => InetSocketOption::ReuseAddress(false).into(),
      | Self::ReusePort => InetSocketOption::ReusePort(true).into(),
      | Self::SendBufferSize => InetSocketOption::SendBufferSize(size).into(),
      | Self::TrafficClass => InetSocketOption::TrafficClass(255).into(),
      | Self::KeepAlive => TcpSocketOption::KeepAlive(true).into(),
      | Self::OobInline => TcpSocketOption::OobInline(true).into(),
      | Self::TcpNoDelay => TcpSocketOption::TcpNoDelay(false).into(),
    }
  }
}

#[derive(Debug, Deserialize)]
struct Observed {
  state: Hooks,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Hooks {
  before_bind: Vec<Setting>,
  after_connect: Vec<Setting>,
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("beforeBind", format!("{:?}", self.state.before_bind)),
      ("afterConnect", format!("{:?}", self.state.after_connect)),
    ]
  }
}

struct Request {
  trail: Rc<RefCell<Trail>>,
  settings: Vec<Setting>,
}

impl ReplayDriver for Request {
  type State = Compared<Observed>;

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    match action {
      | "init" => self.settings.clear(),
      | "step" => {
        let pick = step.nondet_pick("setting").ok_or_else(|| io::Error::other("missing setting"))?;
        self.settings.push(Setting::deserialize(pick.clone())?);
      },
      | "mutantLateReuse" => self.settings = vec![Setting::ReusePort],
      | "mutantEarlyNoDelay" => self.settings = vec![Setting::TcpNoDelay],
      | other => return Err(io::Error::other(format!("unexpected action {other}")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let options: SocketOptions = self.settings.iter().copied().map(Setting::option).collect();
    let applied = |phase| {
      options
        .in_phase(phase)
        .map(|option| {
          self.settings.iter().copied().find(|setting| setting.option() == option).expect("requested option")
        })
        .collect()
    };
    let state =
      Hooks { before_bind: applied(OptionPhase::BeforeBind), after_connect: applied(OptionPhase::AfterConnect) };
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
  let driver = Request { trail: Rc::clone(&trail), settings: Vec::new() };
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
  assert_eq!(differences, Differences::new(), "both ordered hook sequences match");
}

fn rejects_mutants(mode: ReplayMode) {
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
