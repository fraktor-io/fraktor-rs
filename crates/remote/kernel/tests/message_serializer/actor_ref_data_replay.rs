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

//! Replay of `specs/interface/remote_protobuf_actor_ref_data_contract.qnt` on the real
//! [`ProtobufSerializer::serialize_actor_ref`] and [`ProtobufSerializer::deserialize_actor_ref`], with the
//! actors and the resolve cache of a real actor system (#445).

use std::{cell::RefCell, collections::BTreeSet, rc::Rc};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, actor_system::ActorSystem, supervision::ActorError, Actor, ActorContext, Props},
  message::Message,
  serialization::SerializationErrorKind,
};
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::{control::ProtoWriter, serialization::protobuf::ProtobufSerializer};
use quint_connect::runner::{run_test, Config, RunConfig};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::support::{drive, is_cache_mode, replay_cached, start_system, Picks, Replayed};

const NAME: &str = "a";
const BARE_PATH: &str = "pekko://serializers@127.0.0.1:25520/user/a";
const PATH_OF_PEER: &str = "pekko://peer@10.0.0.2:2552/user/b#7";

struct Idle;

impl Actor for Idle {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// A value of a sum type of the spec.
#[derive(Debug, Deserialize)]
struct Variant {
  tag: String,
}

fn variant(tag: &str) -> Value {
  json!({ "tag": tag, "value": null })
}

/// The address at which peers reach the system under test.
fn address() -> Address {
  Address::with_host_port("pekko", "serializers", "127.0.0.1", 25520)
}

/// `ActorRefData` (`WireFormats.proto:50-52`) with `path`.
fn actor_ref_data(path: &str) -> Vec<u8> {
  let mut writer = ProtoWriter::new();
  writer.bytes::<1>(path.as_bytes());
  writer.finish()
}

/// What a reading led to: the data, the recipient, and the actor that had the name then.
type Readings = Rc<RefCell<BTreeSet<[String; 3]>>>;

struct Harness {
  system: ActorSystem,
  /// The actors that have had the name, in turn.
  actors: Vec<ActorRef>,
  written: Value,
  outcome: Value,
  readings: Readings,
}

impl Harness {
  fn new(readings: Readings) -> Self {
    let written = variant("NoData");
    let mut harness = Self { system: start_system(), actors: Vec::new(), written, outcome: variant("Idle"), readings };
    harness.start();
    harness
  }

  /// Another system for each walk, because a system keeps what it resolved.
  fn restart(&mut self) {
    self.system.terminate();
    *self = Self::new(Rc::clone(&self.readings));
  }

  fn start(&mut self) {
    self.actors.push(self.system.actor_of_named(Props::new(|| Idle), NAME).expect("a free name"));
    self.system.run_until_idle();
  }

  fn stop(&mut self) {
    self.system.stop(self.actors.last().expect("an actor"));
    self.system.run_until_idle();
  }

  fn living(&self) -> &'static str {
    match self.actors.iter().position(|actor| !actor.is_terminated()) {
      | None => "Nobody",
      | Some(0) => "First",
      | Some(_) => "Second",
    }
  }

  fn path_of(&self, place: usize) -> String {
    format!("{BARE_PATH}#{}", self.actors[place].uid())
  }

  fn write(&self, reference: &str) -> Vec<u8> {
    let peer;
    let reference = match reference {
      | "First" => &self.actors[0],
      | "Second" => &self.actors[1],
      | "Peer" => {
        peer = self.read(&actor_ref_data(PATH_OF_PEER)).expect("a remote reference");
        &peer
      },
      | other => panic!("`{other}` is not sent"),
    };
    ProtobufSerializer::serialize_actor_ref(&self.system.downgrade(), Some(&address()), reference)
  }

  fn read(&self, bytes: &[u8]) -> Result<ActorRef, SerializationErrorKind> {
    ProtobufSerializer::deserialize_actor_ref(&self.system.downgrade(), Some(&address()), bytes)
      .map_err(|error| error.kind())
  }

  /// The name that the spec has for `bytes`, which must be exactly those of one of its data.
  fn data_in_spec(&self, bytes: &[u8]) -> &'static str {
    let mut known = vec![
      ("BarePath", BARE_PATH.to_owned()),
      ("PathOfFirst", self.path_of(0)),
      ("PathOfPeer", PATH_OF_PEER.to_owned()),
      ("PathWithoutAddress", format!("pekko://serializers/user/{NAME}#{}", self.actors[0].uid())),
    ];
    if self.actors.len() > 1 {
      known.push(("PathOfSecond", self.path_of(1)));
    }
    let data = known.into_iter().find(|(_, path)| actor_ref_data(path) == bytes);
    data.unwrap_or_else(|| panic!("no data of the spec: {bytes:?}")).0
  }

  fn serialize(&mut self, reference: &str) {
    self.written = variant(self.data_in_spec(&self.write(reference)));
  }

  /// A path with a uid is read from the bytes that the serializer writes for its actor.
  fn deserialize(&mut self, data: &str) {
    let bytes = match data {
      | "BarePath" => actor_ref_data(BARE_PATH),
      | "PathOfFirst" => self.write("First"),
      | "PathOfSecond" => self.write("Second"),
      | "PathOfPeer" => actor_ref_data(PATH_OF_PEER),
      | "TextWithoutPath" => actor_ref_data("no path"),
      | "MissingPath" => Vec::new(),
      | other => panic!("`{other}` is not read"),
    };
    let recipient = match self.read(&bytes) {
      | Ok(reference) => self.recipient_in_spec(&reference),
      | Err(kind) => {
        assert_eq!(kind, SerializationErrorKind::NotSerializable);
        self.outcome = variant("Refused");
        return;
      },
    };
    let living = self.living();
    self.readings.borrow_mut().insert([data, recipient, living].map(str::to_owned));
    self.outcome = json!({ "tag": "LedTo", "value": variant(recipient) });
  }

  fn recipient_in_spec(&self, reference: &ActorRef) -> &'static str {
    if *reference == self.system.dead_letters() {
      return "DeadLetters";
    }
    if !reference.is_local() {
      assert_eq!(reference.path().to_string(), PATH_OF_PEER.trim_end_matches("#7"));
      assert_eq!(reference.uid(), 7);
      return "Peer";
    }
    match self.actors.iter().position(|actor| actor == reference) {
      | Some(0) => "First",
      | Some(_) => "Second",
      | None => {
        assert!(reference.is_empty_local(), "no actor of the spec: {reference:?}");
        "Nobody"
      },
    }
  }
}

impl Replayed for Harness {
  fn apply(&mut self, action: &str, picks: &Picks<'_>) {
    match action {
      | "init" => self.restart(),
      | "stop" => self.stop(),
      | "start" => self.start(),
      | write if write == "serialize" || write.starts_with("mutantSerialize") => {
        self.serialize(&picks.get::<Variant>("reference").tag);
      },
      | read if read == "deserialize" || read.starts_with("mutantDeserialize") => {
        self.deserialize(&picks.get::<Variant>("data").tag);
      },
      | other => panic!("the driver does not know the action `{other}`"),
    }
  }

  fn observe(&self) -> Value {
    json!({ "state": {
      "living": variant(self.living()),
      "hasSecond": self.actors.len() > 1,
      "written": self.written,
      "outcome": self.outcome,
    } })
  }
}

impl Drop for Harness {
  fn drop(&mut self) {
    self.system.terminate();
  }
}

fn config(step: &str) -> Config<RunConfig> {
  Config {
    test_name: format!("remote_protobuf_actor_ref_data {step}"),
    gen_config: RunConfig {
      spec: "specs/interface/remote_protobuf_actor_ref_data_contract.qnt".into(),
      main: None,
      init: Some("init".to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(100),
      max_steps: Some(20),
      seed: "0x445".to_owned(),
    },
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_protobuf_actor_ref_data_matches_quint_spec() {
  let readings = Readings::default();
  let (driver, log) = drive("step", Harness::new(Rc::clone(&readings)));
  let outcome = if is_cache_mode() {
    replay_cached(driver, "remote_protobuf_actor_ref_data_contract/step")
  } else {
    run_test(driver, config("step"))
  };
  let actions = ["deserialize", "init", "serialize", "start", "stop"].map(str::to_owned);
  assert_eq!(log.assert_followed(outcome), actions.into());
  // The walks are random, so they must be shown to have met what the cache decides.
  let readings = readings.borrow();
  for met in [
    ["BarePath", "First", "Nobody"],
    ["BarePath", "First", "Second"],
    ["BarePath", "Nobody", "Nobody"],
    ["BarePath", "Second", "Second"],
    ["PathOfFirst", "First", "Second"],
    ["PathOfFirst", "Nobody", "Second"],
    ["PathOfSecond", "Second", "Second"],
  ] {
    assert!(readings.contains(&met.map(str::to_owned)), "no walk met {met:?}");
  }
}

/// Every walk below breaks one rule. The replay must stop at the action that breaks it, and only on
/// what the rule governs.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_protobuf_actor_ref_data_rejects_each_mutant() {
  for (step, action, governed) in [
    ("mutantStepDeserializeBypassesCache", "mutantDeserializeBypassesCache", "state.outcome"),
    ("mutantStepDeserializeForgetsStopped", "mutantDeserializeForgetsStopped", "state.outcome"),
    ("mutantStepDeserializeKeepsNobody", "mutantDeserializeKeepsNobody", "state.outcome"),
    ("mutantStepDeserializeIgnoresUid", "mutantDeserializeIgnoresUid", "state.outcome"),
    ("mutantStepSerializeDropsUid", "mutantSerializeDropsUid", "state.written"),
    ("mutantStepSerializeDropsAddress", "mutantSerializeDropsAddress", "state.written"),
  ] {
    let (driver, log) = drive(step, Harness::new(Readings::default()));
    let entry_id = format!("remote_protobuf_actor_ref_data_contract/{step}");
    let outcome = if is_cache_mode() { replay_cached(driver, &entry_id) } else { run_test(driver, config(step)) };
    log.assert_rejected(outcome, &[action], &[governed]);
  }
}
