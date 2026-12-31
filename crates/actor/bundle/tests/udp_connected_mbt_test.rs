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

//! Replays `udp_connected_contract.qnt` on the extension for UDP with one peer, in an actor system that the test
//! drives.

mod support {
  mod replay_trail;
  mod udp_net;
  mod udp_replay;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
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
    udp::protocol::UdpEndpoint,
    udp_connected::protocol::{Connect, Send, UdpConnectedCommand, UdpConnectedEvent},
    udp_connected::{UdpConnectedExtensionId, UdpConnectedSettings},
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

const MODEL: &str = "udp_connected_contract";
const SPEC: &str = "../kernel/specs/interface/udp_connected_contract.qnt";

const UDP_CONNECTED: &Subject = &Subject { manager: "/system/IO-UDP-CONN", text, start, act };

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

fn start(system: &mut ActorSystem, settings: UdpConnectedSettings, net: UdpNet, dns: DnsExtensionId) -> ActorRef {
  let id = UdpConnectedExtensionId::new(settings, Box::new(net)).with_dns(dns);
  manager_ref(&id, system).expect("the extension starts")
}

/// The name that the model has for an event.
fn text(message: &Message) -> String {
  let event = message.downcast_ref::<UdpConnectedEvent>().unwrap_or_else(|| panic!("{message:?} is no event"));
  match event {
    | UdpConnectedEvent::Connected => "Ready".to_string(),
    | UdpConnectedEvent::Disconnected => "Disconnected".to_string(),
    | UdpConnectedEvent::Received(data) => format!("Received({})", data.len()),
    | UdpConnectedEvent::CommandFailed(failed) => match failed.command().downcast_ref::<UdpConnectedCommand>() {
      | Some(UdpConnectedCommand::Connect(_)) => "ConnectFailed",
      | Some(UdpConnectedCommand::Send(_)) => "WriteFailed",
      | other => panic!("{other:?} does not fail"),
    }
    .to_string(),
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
enum Found {
  Bytes(usize),
  NoPeer,
}

impl From<Found> for Arrival {
  fn from(found: Found) -> Self {
    match found {
      | Found::Bytes(size) => Self::Datagram(vec![7; size], peer()),
      | Found::NoPeer => Self::NoPeer,
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum WantedAck {
  NoAck,
  Token(i32),
}

fn send(bytes: usize, ack: WantedAck) -> UdpConnectedCommand {
  let send = Send::new(ByteString::from_array(&[7; 3], 0, bytes));
  UdpConnectedCommand::Send(match ack {
    | WantedAck::NoAck => send,
    | WantedAck::Token(token) => send.with_ack(Message::new(Ack(token))),
  })
}

fn connect(scene: &mut Scene, remote: Target, refusal: Option<IoError>) {
  let remote = match remote {
    | Target::Address => UdpEndpoint::Address(peer()),
    | Target::Known => UdpEndpoint::named("known", 9),
    | Target::Unanswerable => UdpEndpoint::named("unanswerable", 9),
    | Target::Unknown => UdpEndpoint::named("unknown", 9),
  };
  let connect = Connect::new(scene.party(Role::Handler), remote);
  scene.command(UdpConnectedCommand::Connect(connect), refusal);
}

fn read(scene: &mut Scene, found: &[Found]) {
  scene.arrive(found.iter().copied().map(Arrival::from));
  scene.ready(Interest::Read);
}

fn act(scene: &mut Scene, action: &str, step: &dyn StepView) -> ReplayResult {
  match action {
    | "connect" => {
      let host_opens: bool = pick(step, "hostOpens")?;
      connect(scene, pick(step, "remote")?, (!host_opens).then(|| broken(IoPhase::Open)));
    },
    | "mutantConnectToName" => connect(scene, Target::Known, None),
    | "resolved" => scene.answer(pick(step, "isFound")?),
    | "connected" => scene.complete(|key, op| IoEvent::Connected { key, op, remote: peer(), local: peer() }),
    | "connectBreaks" => {
      scene.complete(|key, op| IoEvent::ConnectFailed { key, op, error: broken(IoPhase::Configure) });
    },
    | "readable" => read(scene, &pick::<Vec<Found>>(step, "arrivals")?),
    | "mutantLimitBatch" => read(scene, &[Found::Bytes(1); 3]),
    | "mutantDeliverEmpty" => read(scene, &[Found::Bytes(0)]),
    | "mutantEndWithPeer" => read(scene, &[Found::NoPeer]),
    | "readBreaks" => {
      scene.arrive([Arrival::Breaks]);
      scene.ready(Interest::Read);
    },
    | "suspendReading" => scene.tell(UdpConnectedCommand::SuspendReading, Role::Commander),
    | "resumeReading" => scene.tell(UdpConnectedCommand::ResumeReading, Role::Commander),
    | "suspendTooLate" => {
      scene.arrive(pick::<Vec<Found>>(step, "arrivals")?.into_iter().map(Arrival::from));
      scene.tell_too_late(UdpConnectedCommand::SuspendReading);
    },
    | "send" => scene.tell(send(pick(step, "bytes")?, pick(step, "ack")?), pick(step, "writer")?),
    | "mutantSendAtOnce" => scene.tell(send(1, WantedAck::Token(1)), Role::Writer),
    | "writable" => {
      scene.take(pick::<HostTaking>(step, "taking")?.into());
      scene.ready(Interest::Write);
    },
    | "mutantSecondTry" => {
      scene.take(Taking::HasNoRoom);
      scene.ready(Interest::Write);
    },
    | "disconnect" | "mutantDisconnectedEarly" => scene.tell(UdpConnectedCommand::Disconnect, Role::Closer),
    | "handlerStops" => scene.stop_handler(),
    | "closed" => scene.closed(),
    | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
  }
  Ok(())
}

/// Replays the walks of `step`. Returns the actions taken, and where the extension leaves the model.
fn replay(step: &str, mode: ReplayMode) -> (Taken, Differences) {
  let (walks, record) = Walks::new(UDP_CONNECTED);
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
    "connect",
    "resolved",
    "connected",
    "connectBreaks",
    "readable",
    "readBreaks",
    "suspendReading",
    "resumeReading",
    "suspendTooLate",
    "send",
    "writable",
    "disconnect",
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
  let one_more = [
    ("inbox", "1", "0"),
    (
      "told",
      "Handler: Received(1), Handler: Received(1)",
      "Handler: Received(1), Handler: Received(1), Handler: Received(1)",
    ),
  ];
  let broken: [(&str, Ways<'_>); 7] = [
    ("mutantConnectToName", &[&[("phase", "opening", "unused"), ("told", "", "Commander: ConnectFailed")]]),
    (
      "mutantSendAtOnce",
      &[
        &[("sent", "1", "0"), ("told", "Writer: Acked(1)", ""), ("writing", "false", "true")],
        &[("sent", "2", "1"), ("told", "Writer: Acked(1)", ""), ("writing", "false", "true")],
      ],
    ),
    (
      "mutantSecondTry",
      &[
        &[("told", "", "Handler: WriteFailed"), ("writing", "true", "false")],
        &[("told", "", "Writer: WriteFailed"), ("writing", "true", "false")],
      ],
    ),
    ("mutantLimitBatch", &[&one_more]),
    ("mutantDeliverEmpty", &[&[("told", "Handler: Received(0)", "")]]),
    (
      "mutantEndWithPeer",
      &[
        &[("phase", "aborting", "open"), ("reading", "false", "true")],
        &[("phase", "aborting", "open"), ("reading", "false", "true"), ("writing", "false", "true")],
      ],
    ),
    ("mutantDisconnectedEarly", &[&[("told", "Closer: Disconnected", "")]]),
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
fn udp_connected_matches_quint_spec() {
  assert_follows_the_contract(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn udp_connected_rejects_each_mutant() {
  assert_rejects_each_broken_model(mode_of_the_run());
}

#[test]
fn udp_connected_matches_cached_walks() {
  assert_follows_the_contract(ReplayMode::Cache);
}

#[test]
fn udp_connected_rejects_each_cached_mutant() {
  assert_rejects_each_broken_model(ReplayMode::Cache);
}
