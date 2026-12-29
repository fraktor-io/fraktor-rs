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

//! Replay of `specs/interface/remote_serializer_fallback_contract.qnt` on the bindings that
//! `ArterySerializationSetup` gives to an actor system (#3578).

use std::sync::Arc;

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, setup::ActorSystemSetup, Identify},
  dispatch::SystemMessage,
  message::Message,
  pattern::StatusReply,
  serialization::{Serialization, SerializationErrorKind, SerializationExtension, SerializationSettings},
};
use fraktor_remote_kernel::kernel::serialization::{
  artery::{ArteryHeartbeatRsp, Flush, FlushAck},
  protobuf::ProtobufTypeRegistry,
  JavaOptional,
};
use quint_connect::runner::{run_test, Config, RunConfig};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::support::{drive, is_cache_mode, replay_cached, start_system_with, Picks, Replayed};

const ARTERY_ROW: &str = "org.apache.pekko.remote.artery.ArteryMessage";
const SERIALIZABLE_ROW: &str = "java.io.Serializable";
/// The rows of the other classes of the spec.
const OTHER_ROWS: [&str; 6] = [
  "org.apache.pekko.dispatch.sysmsg.SystemMessage",
  ProtobufTypeRegistry::GENERATED_MESSAGE,
  "org.apache.pekko.actor.Identify",
  "org.apache.pekko.actor.Address",
  "java.util.Optional",
  "org.apache.pekko.pattern.StatusReply",
];

/// A generated Protobuf message.
struct Generated;

/// A value without content of a sum type of the spec.
#[derive(Debug, Deserialize)]
struct Variant {
  tag: String,
}

fn variant(tag: &str) -> Value {
  json!({ "tag": tag, "value": null })
}

/// The message of a class of the spec.
fn message(class: &str) -> Message {
  match class {
    | "Flush" => Message::new(Flush),
    | "FlushAck" => Message::new(FlushAck::new(1)),
    | "ArteryHeartbeatRsp" => Message::new(ArteryHeartbeatRsp::new(1)),
    | "SystemMessage" => Message::new(SystemMessage::Suspend),
    | "GeneratedMessage" => Message::new(Generated),
    | "Identify" => Message::new(Identify::new("id".to_owned())),
    | "Address" => Message::new(Address::new("pekko", "peer")),
    | "Optional" => Message::new(JavaOptional::empty()),
    | "StatusReply" => Message::new(StatusReply::success("done".to_owned())),
    | other => panic!("the spec has no class `{other}`"),
  }
}

fn with_row(settings: SerializationSettings, row: &str, setting: &str) -> SerializationSettings {
  match setting {
    | "Reference" => settings,
    | "Removed" => settings.with_binding(row, "none"),
    | "ToBytes" => settings.with_binding(row, "bytes"),
    | other => panic!("the spec has no setting `{other}`"),
  }
}

fn start(settings: SerializationSettings) -> ActorSystem {
  let registry = ProtobufTypeRegistry::default().with_type(
    "Generated",
    &[ProtobufTypeRegistry::GENERATED_MESSAGE],
    |_: &Generated| Ok::<_, String>(Vec::new()),
    |_| Ok::<_, String>(Generated),
  );
  start_system_with(ActorSystemSetup::empty().with_setup(registry).with_setup(settings))
}

struct Harness {
  system: ActorSystem,
  serialization: Arc<Serialization>,
  answer: Value,
}

impl Harness {
  fn new(settings: SerializationSettings) -> Self {
    let system = start(settings);
    let serialization = system.extension(&SerializationExtension).expect("the serialization extension");
    Self { system, serialization, answer: variant("NotAsked") }
  }

  fn look_up(&mut self, class: &str) {
    self.answer = match self.serialization.find_serializer_for(&message(class)) {
      | Ok(serializer) => json!({ "tag": "Found", "value": variant(match serializer.class_name() {
        | "org.apache.pekko.serialization.DisabledJavaSerializer" => "Java",
        | "org.apache.pekko.serialization.ByteArraySerializer" => "Bytes",
        | name if name.starts_with("org.apache.pekko.remote.serialization.") => "OfRemoting",
        | other => panic!("no serializer of the spec: {other}"),
      }) }),
      | Err(error) => {
        assert_eq!(error.kind(), SerializationErrorKind::NotSerializable);
        variant("NotSerializable")
      },
    };
  }
}

impl Replayed for Harness {
  fn apply(&mut self, action: &str, picks: &Picks<'_>) {
    let tag = |name| picks.get::<Variant>(name).tag;
    match action {
      | "init" => {
        self.system.terminate();
        let settings = with_row(SerializationSettings::default(), ARTERY_ROW, &tag("artery"));
        let settings = with_row(settings, SERIALIZABLE_ROW, &tag("serializable"));
        let others = tag("others");
        *self = Self::new(OTHER_ROWS.iter().fold(settings, |settings, row| with_row(settings, row, &others)));
      },
      | "lookup"
      | "mutantNoneEndsTheSearch"
      | "mutantNoneEndsTheSearchOfOthers"
      | "mutantEveryClassFallsBack"
      | "mutantNoneKeepsTheRow"
      | "mutantSupertypeFirst" => self.look_up(&tag("class")),
      | other => panic!("the driver does not know the action `{other}`"),
    }
  }

  fn observe(&self) -> Value {
    json!({ "state": { "answer": self.answer } })
  }
}

impl Drop for Harness {
  fn drop(&mut self) {
    self.system.terminate();
  }
}

fn config(step: &str) -> Config<RunConfig> {
  Config {
    test_name: format!("remote_serializer_fallback {step}"),
    gen_config: RunConfig {
      spec: "specs/interface/remote_serializer_fallback_contract.qnt".into(),
      main: None,
      init: Some("init".to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(60),
      max_steps: Some(8),
      seed: "0x3578".to_owned(),
    },
  }
}

fn assert_matches_the_spec(is_cached: bool) {
  let (driver, log) = drive("step", Harness::new(SerializationSettings::default()));
  let outcome = if is_cached {
    replay_cached(driver, "remote_serializer_fallback_contract/step")
  } else {
    run_test(driver, config("step"))
  };
  assert_eq!(log.assert_followed(outcome), ["init", "lookup"].map(str::to_owned).into());
}

/// Every walk below breaks one rule. The replay must stop at the action that breaks it, on the answer.
fn assert_rejects_each_mutant(is_cached: bool) {
  for (step, action) in [
    ("mutantStepNoneEndsTheSearch", "mutantNoneEndsTheSearch"),
    ("mutantStepNoneEndsTheSearchOfOthers", "mutantNoneEndsTheSearchOfOthers"),
    ("mutantStepEveryClassFallsBack", "mutantEveryClassFallsBack"),
    ("mutantStepNoneKeepsTheRow", "mutantNoneKeepsTheRow"),
    ("mutantStepSupertypeFirst", "mutantSupertypeFirst"),
  ] {
    let (driver, log) = drive(step, Harness::new(SerializationSettings::default()));
    let entry_id = format!("remote_serializer_fallback_contract/{step}");
    let outcome = if is_cached { replay_cached(driver, &entry_id) } else { run_test(driver, config(step)) };
    log.assert_rejected(outcome, &[action], &["state.answer"]);
  }
}

#[test]
fn the_bindings_of_remoting_follow_the_cached_walks() {
  assert_matches_the_spec(true);
}

#[test]
fn the_bindings_of_remoting_differ_from_each_mutant_in_the_cached_walks() {
  assert_rejects_each_mutant(true);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_serializer_fallback_matches_quint_spec() {
  assert_matches_the_spec(is_cache_mode());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_serializer_fallback_rejects_each_mutant() {
  assert_rejects_each_mutant(is_cache_mode());
}
