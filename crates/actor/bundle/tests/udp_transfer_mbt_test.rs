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

//! Replays `udp_transfer_contract.qnt` on the UDP extension in an actor system that the test drives.

mod support {
  mod kernel_log_filter_test;
  mod log_line_scenes;
  mod log_lines;
  mod logging_adapter_lines_mbt_test;
  mod replay_trail;
  mod tcp_net;
  mod udp_net;
  mod udp_replay;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
  use tcp_net::TcpNet;
  pub(super) use udp_net::{Arrival, Taking, UdpNet};
  pub(super) use udp_replay::{
    broken, mode_of_the_run, peer, pick, Ack, Observed, Role, Scene, Subject, Taken, Target, Walks, WALKS,
  };
}

use std::io;

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, actor_system::ActorSystem},
  bytes::byte_string::ByteString,
  io::{
    manager_ref,
    udp::protocol::{Bind, Send, SimpleSender, UdpCommand, UdpEndpoint, UdpEvent},
    udp::{UdpExtensionId, UdpSettings},
    DnsExtensionId,
  },
  message::Message,
};
use fraktor_actor_port::io::{
  errors::{IoError, IoPhase},
  requests::Interest,
  IoEvent,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Config as DriverConfig, Driver, Result as ReplayResult, Step};
use serde::Deserialize;

use support::{
  broken, differences_after, mode_of_the_run, peer, pick, Ack, Arrival, Compared, Differences, Observed, Role, Scene,
  Subject, Taken, Taking, Target, UdpNet, Walks, WALKS,
};

const MODEL: &str = "udp_transfer_contract";
const SPEC: &str = "../kernel/specs/interface/udp_transfer_contract.qnt";

const UDP: &Subject = &Subject { manager: "/system/IO-UDP-FF", text, start, act };

struct RealUdp(Walks);

impl ReplayDriver for RealUdp {
  type State = Compared<Observed>;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig::default())
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    self.0.step(step)
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    Ok(self.0.observed())
  }
}

impl Driver for RealUdp {
  type State = Compared<Observed>;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

fn start(system: &mut ActorSystem, settings: UdpSettings, net: UdpNet, dns: DnsExtensionId) -> ActorRef {
  let id = UdpExtensionId::new(settings, Box::new(net)).with_dns(dns);
  manager_ref(&id, system).expect("the extension starts")
}

/// The name that the model has for an event.
fn text(message: &Message) -> String {
  let event = message.downcast_ref::<UdpEvent>().unwrap_or_else(|| panic!("{message:?} is no event"));
  match event {
    | UdpEvent::Received { data, sender } => {
      assert_eq!(*sender, peer(), "the datagram names its sender");
      format!("Received({})", data.len())
    },
    | UdpEvent::Bound(_) => "Bound".to_string(),
    | UdpEvent::SimpleSenderReady => "SimpleSenderReady".to_string(),
    | UdpEvent::Unbound => "Unbound".to_string(),
    | UdpEvent::CommandFailed(failed) => match failed.command().downcast_ref::<UdpCommand>() {
      | Some(UdpCommand::Bind(_)) => "BindFailed".to_string(),
      | Some(UdpCommand::SimpleSender(_)) => "SimpleSenderFailed".to_string(),
      | Some(UdpCommand::Send(send)) => {
        let target = match send.target() {
          | UdpEndpoint::Address(_) => "Address",
          | UdpEndpoint::Named { host, .. } => match host.as_str() {
            | "known" => "Known",
            | "unanswerable" => "Unanswerable",
            | _ => "Unknown",
          },
        };
        format!("SendFailed({target})")
      },
      | other => panic!("{other:?} does not fail"),
    },
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum OpenAnswer {
  Opens,
  CannotCreate,
  Refuses,
}

impl OpenAnswer {
  fn refusal(self) -> Option<IoError> {
    match self {
      | Self::Opens => None,
      | Self::CannotCreate => Some(broken(IoPhase::Open)),
      | Self::Refuses => Some(broken(IoPhase::Configure)),
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum HostTaking {
  Takes,
  HasNoRoom,
  Breaks,
}

impl From<HostTaking> for Taking {
  fn from(taking: HostTaking) -> Self {
    match taking {
      | HostTaking::Takes => Self::Takes,
      | HostTaking::HasNoRoom => Self::HasNoRoom,
      | HostTaking::Breaks => Self::Breaks,
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum WantedAck {
  NoAck,
  Token(i32),
}

fn arrivals(sizes: &[usize]) -> impl Iterator<Item = Arrival> + '_ {
  sizes.iter().map(|size| Arrival::Datagram(vec![7; *size], peer()))
}

fn send(bytes: usize, target: Target, ack: WantedAck) -> UdpCommand {
  let target = match target {
    | Target::Address => UdpEndpoint::Address(peer()),
    | Target::Known => UdpEndpoint::named("known", 9),
    | Target::Unanswerable => UdpEndpoint::named("unanswerable", 9),
    | Target::Unknown => UdpEndpoint::named("unknown", 9),
  };
  let send = Send::new(ByteString::from_array(&[7; 3], 0, bytes), target);
  UdpCommand::Send(match ack {
    | WantedAck::NoAck => send,
    | WantedAck::Token(token) => send.with_ack(Message::new(Ack(token))),
  })
}

fn act(scene: &mut Scene, action: &str, step: &dyn StepView) -> ReplayResult {
  match action {
    | "bind" => {
      let bind = Bind::new(scene.party(Role::Handler), peer());
      scene.command(UdpCommand::Bind(bind), pick::<OpenAnswer>(step, "answer")?.refusal());
    },
    | "mutantTellOfCreator" => {
      let bind = Bind::new(scene.party(Role::Handler), peer());
      scene.command(UdpCommand::Bind(bind), OpenAnswer::CannotCreate.refusal());
    },
    | "simpleSender" => {
      let refusal = pick::<OpenAnswer>(step, "answer")?.refusal();
      scene.command(UdpCommand::SimpleSender(SimpleSender::default()), refusal);
    },
    | "openEnds" => scene.complete(|key, op| IoEvent::Bound { key, op, local: peer() }),
    | "openBreaks" => {
      scene.complete(|key, op| IoEvent::BindFailed { key, op, error: broken(IoPhase::Configure) });
    },
    | "readable" => {
      scene.arrive(arrivals(&pick::<Vec<usize>>(step, "arrivals")?));
      scene.ready(Interest::Read);
    },
    | "mutantReadWithoutLimit" => {
      scene.arrive(arrivals(&[1, 1, 1]));
      scene.ready(Interest::Read);
    },
    | "readBreaks" => {
      scene.arrive(arrivals(&pick::<Vec<usize>>(step, "arrivals")?).chain([Arrival::Breaks]));
      scene.ready(Interest::Read);
    },
    | "suspendReading" => scene.tell(UdpCommand::SuspendReading, Role::Commander),
    | "resumeReading" => scene.tell(UdpCommand::ResumeReading, Role::Commander),
    | "suspendTooLate" => {
      scene.arrive(arrivals(&pick::<Vec<usize>>(step, "arrivals")?));
      scene.tell_too_late(UdpCommand::SuspendReading);
    },
    | "mutantStaySuspended" => {
      scene.arrive(arrivals(&[1]));
      scene.tell_too_late(UdpCommand::SuspendReading);
    },
    | "send" => {
      scene.take(pick::<HostTaking>(step, "taking")?.into());
      let command = send(pick(step, "bytes")?, pick(step, "target")?, pick(step, "ack")?);
      scene.tell(command, pick(step, "writer")?);
      scene.answer(true);
    },
    | "mutantForgetRetry" => {
      scene.take(Taking::HasNoRoom);
      scene.tell(send(1, Target::Address, WantedAck::NoAck), Role::Writer);
    },
    | "mutantNameFailureStops" => {
      scene.take(Taking::Breaks);
      scene.tell(send(1, Target::Known, WantedAck::NoAck), Role::Writer);
    },
    | "writable" => {
      scene.take(pick::<HostTaking>(step, "taking")?.into());
      scene.ready(Interest::Write);
    },
    | "mutantThirdTry" => {
      scene.take(Taking::HasNoRoom);
      scene.ready(Interest::Write);
    },
    | "unbind" | "mutantUnboundEarly" => scene.tell(UdpCommand::Unbind, Role::Closer),
    | "handlerStops" => scene.stop_handler(),
    | "closed" => scene.closed(),
    | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
  }
  Ok(())
}

/// Replays the walks of `step`. Returns the actions taken, and where the extension leaves the model.
fn replay(step: &str, mode: ReplayMode) -> (Taken, Differences) {
  let (walks, record) = Walks::new(UDP);
  let driver = RealUdp(walks);
  let config = Config {
    test_name: format!("{MODEL}::{step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MODEL.to_string()),
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(WALKS.0),
      max_steps: Some(WALKS.1),
      seed: "0x63".to_string(),
    },
  };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  record.outcome(step)
}

fn assert_follows_the_contract(mode: ReplayMode) {
  let mut taken = Taken::new();
  for step in ["step", "transferStep"] {
    let (actions, differences) = replay(step, mode);
    assert!(differences.is_empty(), "the extension left the model in {step}: {differences:#?}");
    taken.extend(actions);
  }
  let actions = [
    "init",
    "bind",
    "simpleSender",
    "openEnds",
    "openBreaks",
    "readable",
    "readBreaks",
    "suspendReading",
    "resumeReading",
    "suspendTooLate",
    "send",
    "writable",
    "unbind",
    "handlerStops",
    "closed",
  ];
  assert_eq!(taken, actions.map(str::to_owned).into(), "each action is taken");
}

/// The ways in which a walk may leave a broken model. Each is every field that differs then, with its
/// value in the model and its value in the system.
type Ways<'a> = &'a [&'a [(&'static str, &'a str, &'a str)]];

/// The extension leaves each broken model at the broken step and nowhere else. The first value is the one of
/// the model.
fn assert_rejects_each_broken_model(mode: ReplayMode) {
  let broken: [(&str, Ways<'_>); 7] = [
    ("mutantForgetRetry", &[&[("told", "Writer: SendFailed(Address)", ""), ("writing", "false", "true")]]),
    (
      "mutantThirdTry",
      &[
        &[("told", "", "Handler: SendFailed(Address)"), ("writing", "true", "false")],
        &[("told", "", "Writer: SendFailed(Address)"), ("writing", "true", "false")],
      ],
    ),
    ("mutantTellOfCreator", &[&[("told", "Commander: BindFailed", "")]]),
    (
      "mutantNameFailureStops",
      &[
        &[
          ("inbox", "0", "1"),
          ("phase", "aborting", "open"),
          ("reading", "false", "true"),
          ("told", "", "Writer: SendFailed(Known)"),
        ],
        &[("phase", "aborting", "open"), ("reading", "false", "true"), ("told", "", "Writer: SendFailed(Known)")],
        &[("phase", "aborting", "open"), ("told", "", "Writer: SendFailed(Known)")],
      ],
    ),
    (
      "mutantReadWithoutLimit",
      &[&[
        ("inbox", "0", "1"),
        (
          "told",
          "Handler: Received(1), Handler: Received(1), Handler: Received(1)",
          "Handler: Received(1), Handler: Received(1)",
        ),
      ]],
    ),
    ("mutantStaySuspended", &[&[("reading", "false", "true")]]),
    ("mutantUnboundEarly", &[&[("told", "Closer: Unbound", "")]]),
  ];
  for (mutant, found) in broken {
    let step = mutant.replacen("mutant", "mutantStep", 1);
    let (_, differences) = replay(&step, mode);
    let expected: Differences = found.iter().flat_map(|found| differences_after(mutant, found)).collect();
    assert_eq!(differences, expected, "{step}: where the extension leaves the model");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn udp_transfer_matches_quint_spec() {
  assert_follows_the_contract(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn udp_transfer_rejects_each_mutant() {
  assert_rejects_each_broken_model(mode_of_the_run());
}

#[test]
fn udp_transfer_matches_cached_walks() {
  assert_follows_the_contract(ReplayMode::Cache);
}

#[test]
fn udp_transfer_rejects_each_cached_mutant() {
  assert_rejects_each_broken_model(ReplayMode::Cache);
}
