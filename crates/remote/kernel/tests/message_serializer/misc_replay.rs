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

//! Replay of `specs/interface/remote_misc_messages_contract.qnt` on the real [`MiscMessageSerializer`], which the
//! serialization of an actor system calls (#445).

use std::sync::Arc;

use fraktor_actor_kernel::kernel::{
  actor::actor_system::ActorSystem,
  message::Message,
  serialization::{NullSerializer, Serialization, SerializationErrorKind, SerializationExtension, Serializers},
};
use fraktor_remote_kernel::kernel::{
  control::ProtoWriter,
  remote_watcher::heartbeat_message::{RemoteWatcherHeartbeat, RemoteWatcherHeartbeatRsp},
  serialization::{JavaOptional, MiscMessageSerializer},
};
use fraktor_stream_kernel::kernel::traversal::NotUsed;
use quint_connect::runner::{run_test, Config, RunConfig};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::support::{drive, is_cache_mode, replay_cached, start_system, Picks, Replayed};

const TEXT: &str = "value";
const MANIFESTS: [(&str, &str); 6] = [
  ("NoManifest", ""),
  ("ManifestC", "C"),
  ("ManifestH", "H"),
  ("ManifestNu", "NU"),
  ("ManifestRwhb", "RWHB"),
  ("ManifestRwhr", "RWHR"),
];

/// A value of a sum type of the spec.
#[derive(Debug, Deserialize)]
struct Variant {
  tag: String,
  value: Value,
}

#[derive(Debug, Deserialize)]
struct Frame {
  manifest: Variant,
  payload: Variant,
}

fn variant(tag: &str, value: Value) -> Value {
  json!({ "tag": tag, "value": value })
}

fn plain(tag: &str) -> Value {
  variant(tag, Value::Null)
}

/// An integer of the spec, which `quint-connect` hands over as a decimal string.
fn integer(value: &Value) -> i64 {
  value.as_i64().or_else(|| value.as_str()?.parse().ok()).unwrap_or_else(|| panic!("no integer: {value}"))
}

/// The bytes of `ContainerFormats.Option` with a payload.
fn option_bytes(enclosed: &[u8], serializer: u64) -> Vec<u8> {
  let mut payload = ProtoWriter::new();
  payload.bytes::<1>(enclosed);
  payload.varint::<2>(serializer);
  let mut option = ProtoWriter::new();
  option.bytes::<1>(&payload.finish());
  option.finish()
}

/// The payloads of the spec that have no number in them, with their bytes.
fn fixed_payloads() -> [(&'static str, Vec<u8>); 4] {
  [
    ("NoBytes", Vec::new()),
    // An unknown field 2.
    ("NoValueField", b"\x10\x01".to_vec()),
    ("NullPayload", option_bytes(b"", 0)),
    ("TextPayload", option_bytes(TEXT.as_bytes(), 20)),
  ]
}

fn payload_bytes(payload: &Variant) -> Vec<u8> {
  if payload.tag == "Uid" {
    let half = |name: &str| u64::try_from(integer(&payload.value[name])).expect("a half is not negative");
    let mut writer = ProtoWriter::new();
    writer.varint::<1>((half("high") << 32) | half("low"));
    return writer.finish();
  }
  let fixed = fixed_payloads().into_iter().find(|(name, _)| *name == payload.tag);
  fixed.unwrap_or_else(|| panic!("unknown payload `{}`", payload.tag)).1
}

/// Reads the varint of field 1 on its own, without the reader under test.
fn uid_of(bytes: &[u8]) -> u64 {
  let (key, digits) = bytes.split_first().expect("a key");
  assert_eq!(*key, 0x08, "field 1 is a varint");
  let (last, rest) = digits.split_last().expect("a varint");
  assert!(*last < 0x80 && rest.iter().all(|digit| *digit >= 0x80), "one varint: {bytes:?}");
  digits.iter().rev().fold(0, |uid, digit| (uid << 7) | u64::from(digit & 0x7f))
}

fn payload_in_spec(manifest: &str, bytes: &[u8]) -> Value {
  if let Some((name, _)) = fixed_payloads().into_iter().find(|(_, fixed)| fixed == bytes) {
    return plain(name);
  }
  assert_eq!(manifest, "RWHR", "no payload of the spec: {bytes:?}");
  let uid = uid_of(bytes);
  variant("Uid", json!({ "high": uid >> 32, "low": uid & u64::from(u32::MAX) }))
}

fn content_in_spec(value: Option<&Message>) -> Value {
  match value {
    | None => plain("Absent"),
    | Some(value) if NullSerializer::is_null_message(value) => plain("Null"),
    | Some(value) => {
      assert_eq!(value.downcast_ref::<String>().map(String::as_str), Some(TEXT));
      plain("Text")
    },
  }
}

fn message_in_spec(message: &Message) -> Value {
  if let Some(option) = message.downcast_ref::<Option<Message>>() {
    variant("ScalaOption", content_in_spec(option.as_ref()))
  } else if let Some(optional) = message.downcast_ref::<JavaOptional>() {
    variant("JavaOptional", content_in_spec(optional.get()))
  } else if message.is::<NotUsed>() {
    plain("NotUsed")
  } else if message.is::<RemoteWatcherHeartbeat>() {
    plain("Heartbeat")
  } else {
    let response = message.downcast_ref::<RemoteWatcherHeartbeatRsp>().expect("a message of the spec");
    variant("HeartbeatRsp", json!(response.address_uid()))
  }
}

fn content(value: &Value) -> Option<Message> {
  match value["tag"].as_str().expect("a content") {
    | "Absent" => None,
    | "Null" => Some(NullSerializer::null_message()),
    | "Text" => Some(Message::new(TEXT.to_owned())),
    | other => panic!("unknown content `{other}`"),
  }
}

fn message(message: &Variant) -> Message {
  match message.tag.as_str() {
    | "ScalaOption" => Message::new(content(&message.value)),
    | "JavaOptional" => Message::new(match content(&message.value) {
      | Some(value) => JavaOptional::of(value).expect("a value"),
      | None => JavaOptional::empty(),
    }),
    | "NotUsed" => Message::new(NotUsed),
    | "Heartbeat" => Message::new(RemoteWatcherHeartbeat),
    | "HeartbeatRsp" => Message::new(uid_response(integer(&message.value))),
    | other => panic!("unknown message `{other}`"),
  }
}

fn uid_response(uid: i64) -> RemoteWatcherHeartbeatRsp {
  RemoteWatcherHeartbeatRsp::new(i32::try_from(uid).expect("an Int"))
}

fn answer(message: &Message) -> Value {
  variant("Got", message_in_spec(message))
}

struct Harness {
  system: ActorSystem,
  serialization: Arc<Serialization>,
  sent: Value,
  manifest: String,
  bytes: Vec<u8>,
  received: Value,
  /// The message behind `received`, which can be sent back.
  message: Option<Message>,
}

impl Harness {
  fn new() -> Self {
    let system = start_system();
    let serialization = system.extension(&SerializationExtension).expect("the serialization extension");
    let (manifest, bytes) = (String::new(), Vec::new());
    Self { system, serialization, sent: plain("Nothing"), manifest, bytes, received: plain("Nothing"), message: None }
  }

  fn arrive(&mut self, sent: Value, manifest: &str, bytes: Vec<u8>) {
    self.sent = sent;
    manifest.clone_into(&mut self.manifest);
    self.bytes = bytes;
    self.received = plain("Nothing");
    self.message = None;
  }

  fn write(&mut self, message: &Message) {
    let serializer = self.serialization.find_serializer_for(message).expect("a bound serializer");
    assert_eq!(serializer.class_name(), MiscMessageSerializer::NAME);
    let manifest = Serializers::manifest_for(serializer.as_ref(), message, self.serialization.types());
    let bytes = serializer.to_binary(message).expect("serialized bytes");
    self.arrive(answer(message), &manifest.expect("a manifest"), bytes);
  }

  fn make_null_optional(&mut self) {
    match JavaOptional::of(NullSerializer::null_message()) {
      | Ok(optional) => self.write(&Message::new(optional)),
      | Err(error) => {
        assert_eq!(error.kind(), SerializationErrorKind::IllegalArgument);
        self.arrive(plain("Refused"), "", Vec::new());
      },
    }
  }

  fn read(&mut self) {
    let id = MiscMessageSerializer::DEFAULT_ID;
    self.message = self.serialization.deserialize(&self.bytes, id, &self.manifest).ok();
    self.received = self.message.as_ref().map_or_else(|| plain("Refused"), answer);
  }
}

impl Replayed for Harness {
  /// A mutant takes the step that the rule it breaks is about.
  fn apply(&mut self, action: &str, picks: &Picks<'_>) {
    match action {
      | "init" => self.arrive(plain("Nothing"), "", Vec::new()),
      | "write" => self.write(&message(&picks.get("message"))),
      | "mutantWriteUidWithoutSign" => self.write(&Message::new(uid_response(-1))),
      | "mutantWriteNotUsedAsHeartbeat" => self.write(&Message::new(NotUsed)),
      | "mutantWriteHeartbeatAsNotUsed" => self.write(&Message::new(RemoteWatcherHeartbeat)),
      | "mutantWriteHeartbeatRspAsHeartbeat" => self.write(&Message::new(uid_response(65_537))),
      | "arrive" => {
        let Frame { manifest, payload } = picks.get("frame");
        let (_, name) = MANIFESTS.iter().find(|(tag, _)| *tag == manifest.tag).expect("a manifest of the spec");
        self.arrive(plain("Nothing"), name, payload_bytes(&payload));
      },
      | "makeNullOptional" | "mutantMakeNullOptional" => self.make_null_optional(),
      | "sendBack" | "mutantSendBackOptionalAsOption" => {
        let message = self.message.take().expect("the spec has read a message");
        self.write(&message);
      },
      | "read" => self.read(),
      | mutant if mutant.starts_with("mutantRead") => self.read(),
      | other => panic!("the driver does not know the action `{other}`"),
    }
  }

  fn observe(&self) -> Value {
    let (manifest, _) = MANIFESTS.iter().find(|(_, name)| *name == self.manifest).expect("a manifest of the spec");
    json!({ "state": {
      "sent": self.sent,
      "manifest": plain(manifest),
      "payload": payload_in_spec(&self.manifest, &self.bytes),
      "received": self.received,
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
    test_name: format!("remote_misc_messages {step}"),
    gen_config: RunConfig {
      spec: "specs/interface/remote_misc_messages_contract.qnt".into(),
      main: None,
      init: Some("init".to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(20),
      max_steps: Some(40),
      seed: "0x445".to_owned(),
    },
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_misc_messages_matches_quint_spec() {
  let (driver, log) = drive("step", Harness::new());
  let outcome = if is_cache_mode() {
    replay_cached(driver, "remote_misc_messages_contract/step")
  } else {
    run_test(driver, config("step"))
  };
  let actions = ["arrive", "init", "makeNullOptional", "read", "sendBack", "write"];
  assert_eq!(log.assert_followed(outcome), actions.map(str::to_owned).into());
}

/// Every walk below breaks one rule. The replay must stop at the action that breaks it, and only on
/// what the rule governs.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_misc_messages_rejects_each_mutant() {
  let (manifest, received) = (["state.manifest"].as_slice(), ["state.received"].as_slice());
  for (step, action, governed) in [
    ("mutantStepSendBackOptionalAsOption", "mutantSendBackOptionalAsOption", manifest),
    ("mutantStepReadOptionalAsOption", "mutantReadOptionalAsOption", received),
    ("mutantStepReadNullOptional", "mutantReadNullOptional", received),
    ("mutantStepMakeNullOptional", "mutantMakeNullOptional", &["state.sent", "state.manifest", "state.payload"]),
    ("mutantStepWriteUidWithoutSign", "mutantWriteUidWithoutSign", &["state.payload"]),
    ("mutantStepReadUidWithoutSign", "mutantReadUidWithoutSign", received),
    ("mutantStepReadRefusesLongUid", "mutantReadRefusesLongUid", received),
    ("mutantStepWriteNotUsedAsHeartbeat", "mutantWriteNotUsedAsHeartbeat", manifest),
    ("mutantStepWriteHeartbeatAsNotUsed", "mutantWriteHeartbeatAsNotUsed", manifest),
    ("mutantStepWriteHeartbeatRspAsHeartbeat", "mutantWriteHeartbeatRspAsHeartbeat", manifest),
  ] {
    let (driver, log) = drive(step, Harness::new());
    let entry_id = format!("remote_misc_messages_contract/{step}");
    let outcome = if is_cache_mode() { replay_cached(driver, &entry_id) } else { run_test(driver, config(step)) };
    log.assert_rejected(outcome, &[action], governed);
  }
}
