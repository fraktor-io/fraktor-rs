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

//! Replay of `specs/interface/remote_throwable_contract.qnt` on the real [`MiscMessageSerializer`], which
//! the serialization of an actor system calls (#2933).

use std::{error::Error, io, mem::replace, sync::Arc};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    supervision::{ActorError, StackTraceElement, Throwable},
  },
  message::Message,
  routing::TimeoutError,
  serialization::{Serialization, SerializationErrorKind, SerializationExtension, Serializers},
  Done,
};
use fraktor_remote_kernel::kernel::{
  control::{ControlPayload, ProtoWriter},
  serialization::{MiscMessageSerializer, ThrowableNotSerializableError},
};
use quint_connect::runner::{run_test, Config, RunConfig};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::support::{
  drive, failure_setup, is_cache_mode, replay_cached, start_system_with, BoundError, Picks, Replayed, UnboundError,
};

const TEXT: &str = "the text of the failure";
/// The names of the classes of the spec, beside those of the test types.
const TIMEOUT: &str = "java.util.concurrent.TimeoutException";
const REPLACEMENT: &str = "org.apache.pekko.remote.serialization.ThrowableNotSerializableException";
const STRANGER: &str = "com.example.Stranger";

/// A value of a sum type of the spec.
#[derive(Debug, Clone, Deserialize)]
struct Variant {
  tag: String,
  /// The class of a `CausedBy`.
  value: Value,
}

impl Variant {
  fn class_name(&self) -> &'static str {
    class_name(self.value["tag"].as_str().expect("a class"))
  }

  fn json(&self) -> Value {
    let value = if self.tag == "CausedBy" { tagged(self.value["tag"].as_str().expect("a class")) } else { Value::Null };
    json!({ "tag": self.tag, "value": value })
  }
}

fn tagged(tag: &str) -> Value {
  json!({ "tag": tag, "value": null })
}

/// The name that a class of the spec has in the system under test.
fn class_name(class: &str) -> &'static str {
  match class {
    | "TestException" => BoundError::NAME,
    | "TimeoutException" => TIMEOUT,
    | "Replacement" => REPLACEMENT,
    | "IllegalStateException" => UnboundError::NAME,
    | "Stranger" => STRANGER,
    | other => panic!("the spec has no class `{other}`"),
  }
}

/// The class of the spec with this name.
fn class_in_spec(name: &str) -> Value {
  tagged(match name {
    | BoundError::NAME => "TestException",
    | TIMEOUT => "TimeoutException",
    | REPLACEMENT => "Replacement",
    | UnboundError::NAME => "IllegalStateException",
    | STRANGER => "Stranger",
    | other => panic!("no class of the spec has the name `{other}`"),
  })
}

fn throwable_frame(class: &Value, cause: &Value, defect: &str, trace: &str) -> Value {
  let frame = json!({ "class": class, "cause": cause, "defect": tagged(defect), "trace": tagged(trace) });
  json!({ "tag": "ThrowableFrame", "value": frame })
}

/// `ContainerFormats.Payload`, whose serializer is this one unless it is left out.
fn payload(enclosed: &[u8], manifest: &str, has_serializer: bool) -> Vec<u8> {
  let mut writer = ProtoWriter::new();
  writer.bytes::<1>(enclosed);
  if has_serializer {
    writer.varint::<2>(16);
  }
  writer.bytes::<4>(manifest.as_bytes());
  writer.finish()
}

fn replacement_bytes() -> Vec<u8> {
  let mut writer = ProtoWriter::new();
  writer.bytes::<1>(b"the message of the replacement");
  writer.bytes::<2>(TEXT.as_bytes());
  writer.bytes::<3>(STRANGER.as_bytes());
  writer.finish()
}

/// The payload of the cause that a peer sends.
fn cause_payload(cause: &Variant, has_serializer: bool) -> Option<Vec<u8>> {
  match cause.tag.as_str() {
    // A serializer can be missing only in a payload.
    | "NoCause" if has_serializer => None,
    | "NoCause" | "CausedByNoFailure" => Some(payload(&[], "K", has_serializer)),
    | "CausedByUnreadable" => Some(payload(&[], "INVALID", has_serializer)),
    | "CausedBy" if cause.class_name() == REPLACEMENT => Some(payload(&replacement_bytes(), "TNSEX", has_serializer)),
    | "CausedBy" => Some(payload(&failure_bytes(cause.class_name(), None, "Intact", "PeerTrace"), "F", has_serializer)),
    | other => panic!("the spec has no cause `{other}`"),
  }
}

/// The one element of the stack trace that a peer writes.
fn element_bytes(defect: &str) -> Vec<u8> {
  let mut element = ProtoWriter::new();
  for write in [ProtoWriter::bytes::<1>, ProtoWriter::bytes::<2>, ProtoWriter::bytes::<3>] {
    write(&mut element, b"peer");
  }
  if defect != "WithoutLineNumber" {
    element.varint::<4>(7);
  }
  element.finish()
}

/// What the spec calls the frames of a failure that has been read.
fn trace_of(error: &impl Throwable) -> &'static str {
  if error.stack_trace().is_empty() {
    return "NoTrace";
  }
  assert_eq!(error.stack_trace(), [StackTraceElement::new("peer", "peer", Some("peer".to_owned()), 7)]);
  "PeerTrace"
}

/// `ContainerFormats.Throwable` as a peer writes it.
fn failure_bytes(class: &str, cause: Option<&[u8]>, defect: &str, trace: &str) -> Vec<u8> {
  let mut writer = ProtoWriter::new();
  if defect != "WithoutClassName" {
    writer.bytes::<1>(class.as_bytes());
  }
  writer.bytes::<2>(TEXT.as_bytes());
  if let Some(cause) = cause {
    writer.bytes::<3>(cause);
  }
  if trace == "PeerTrace" {
    writer.bytes::<4>(&element_bytes(defect));
  }
  writer.finish()
}

/// The error of this system that a class of the spec stands for.
fn cause_of(class: &str) -> ActorError {
  let text = TEXT.to_owned();
  match class {
    | BoundError::NAME => BoundError::new(text).into(),
    | TIMEOUT => TimeoutError::new(text).into(),
    | REPLACEMENT => ThrowableNotSerializableError::new(text, STRANGER).into(),
    | UnboundError::NAME => UnboundError::new(text).into(),
    // The registry does not have the errors of the standard library.
    | STRANGER => io::Error::other(text).into(),
    | other => panic!("no error stands for `{other}`"),
  }
}

/// The class of a failure that has been read, whose text must be the one that was sent.
fn class_of(error: &(dyn Error + 'static)) -> Value {
  if let Some(replacement) = error.downcast_ref::<ThrowableNotSerializableError>() {
    assert_eq!(replacement.original_message(), TEXT);
    return tagged("Replacement");
  }
  assert_eq!(error.to_string(), TEXT);
  tagged(if error.is::<BoundError>() {
    "TestException"
  } else {
    assert!(error.is::<TimeoutError>(), "{error:?}");
    "TimeoutException"
  })
}

fn rebuilt(error: &(impl Throwable + 'static)) -> Value {
  let cause =
    error.source().map_or_else(|| tagged("NoCause"), |cause| json!({ "tag": "CausedBy", "value": class_of(cause) }));
  json!({ "tag": "Rebuilt", "value": { "class": class_of(error), "cause": cause, "trace": tagged(trace_of(error)) } })
}

/// What the spec calls a message that has been read.
fn outcome_of(message: &Message) -> Value {
  if message.is::<Done>() {
    return tagged("ReadDone");
  }
  if let Some(replacement) = message.downcast_ref::<ThrowableNotSerializableError>() {
    assert_eq!(replacement.original_message(), TEXT);
    let name = match replacement.original_class_name() {
      | "unknown" => tagged("UnknownName"),
      | name => json!({ "tag": "NameOf", "value": class_in_spec(name) }),
    };
    return json!({ "tag": "Replaced", "value": name });
  }
  match message.downcast_ref::<BoundError>() {
    | Some(error) => rebuilt(error),
    | None => rebuilt(message.downcast_ref::<TimeoutError>().expect("a failure of the spec")),
  }
}

/// What the spec calls the bytes that the serializer has written.
fn written_wire(manifest: &str, bytes: &[u8]) -> Value {
  if manifest == "DONE" {
    assert!(bytes.is_empty());
    return tagged("DoneFrame");
  }
  assert_eq!(manifest, "F");
  let frame = ControlPayload::Message(bytes);
  assert_eq!(text_of(&frame, 2).as_deref(), Some(TEXT));
  let payload = frame.nested(3);
  let enclosed = payload.nested(1);
  let cause = match text_of(&payload, 4).as_deref() {
    | None => tagged("NoCause"),
    | Some("TNSEX") => json!({ "tag": "CausedBy", "value": tagged("Replacement") }),
    | Some("F") => json!({ "tag": "CausedBy", "value": class_in_spec(&text_of(&enclosed, 1).expect("a class name")) }),
    | Some(other) => panic!("no cause of the spec has the manifest `{other}`"),
  };
  let trace = match frame.bytes(4).expect("well-formed bytes") {
    | None => "NoTrace",
    | Some(element) => {
      assert_eq!(element, element_bytes("Intact"));
      "PeerTrace"
    },
  };
  throwable_frame(&class_in_spec(&text_of(&frame, 1).expect("a class name")), &cause, "Intact", trace)
}

fn text_of(message: &ControlPayload<'_>, field: u32) -> Option<String> {
  let bytes = message.bytes(field).expect("well-formed bytes");
  bytes.map(|bytes| String::from_utf8(bytes.to_vec()).expect("text"))
}

struct Harness {
  system: ActorSystem,
  serialization: Arc<Serialization>,
  /// The manifest and the bytes on their way.
  frame: Option<(String, Vec<u8>)>,
  wire: Value,
  read: Value,
  outcome: Value,
  /// The message that was read last.
  message: Option<Message>,
  calls: usize,
}

impl Harness {
  fn new() -> Self {
    let system = start_system_with(failure_setup());
    let serialization = system.extension(&SerializationExtension).expect("the serialization extension");
    let (wire, read, outcome) = (tagged("Empty"), tagged("Empty"), tagged("Idle"));
    Self { system, serialization, frame: None, wire, read, outcome, message: None, calls: 0 }
  }

  fn restart(&mut self) {
    self.frame = None;
    self.message = None;
    (self.wire, self.read, self.outcome) = (tagged("Empty"), tagged("Empty"), tagged("Idle"));
    self.calls = 0;
  }

  fn write(&mut self, message: &Message) {
    let serializer = self.serialization.find_serializer_for(message).expect("a bound serializer");
    assert_eq!(serializer.identifier(), MiscMessageSerializer::DEFAULT_ID);
    let manifest = Serializers::manifest_for(serializer.as_ref(), message, self.serialization.types());
    let manifest = manifest.expect("a manifest");
    let bytes = serializer.to_binary(message).expect("bytes");
    let wire = written_wire(&manifest, &bytes);
    self.send(wire, manifest.into_owned(), bytes);
  }

  fn write_failure(&mut self, class: &str, cause: &Variant) {
    let text = TEXT.to_owned();
    let message = match (class, cause.tag.as_str()) {
      | ("TestException", "NoCause") => Message::new(BoundError::new(text)),
      | ("TestException", "CausedBy") => Message::new(BoundError::caused(text, cause_of(cause.class_name()))),
      | ("TimeoutException", "NoCause") => Message::new(TimeoutError::new(text)),
      | other => panic!("the spec does not write {other:?}"),
    };
    self.write(&message);
  }

  fn arrive(&mut self, class: &str, cause: &Variant, defect: &str, trace: &str) {
    let enclosed = cause_payload(cause, defect != "WithoutSerializer");
    let bytes = failure_bytes(class_name(class), enclosed.as_deref(), defect, trace);
    self.send(throwable_frame(&tagged(class), &cause.json(), defect, trace), "F".to_owned(), bytes);
  }

  /// Writes the failure that was read last.
  fn resend(&mut self) {
    let message = self.message.take().expect("the spec has read a failure");
    self.write(&message);
  }

  fn send(&mut self, wire: Value, manifest: String, bytes: Vec<u8>) {
    self.wire = wire;
    self.frame = Some((manifest, bytes));
    self.outcome = tagged("Idle");
    self.calls += 1;
  }

  fn read(&mut self) {
    let (manifest, bytes) = self.frame.take().expect("the spec has a frame");
    self.outcome = match self.serialization.deserialize(&bytes, MiscMessageSerializer::DEFAULT_ID, &manifest) {
      | Ok(message) => {
        let outcome = outcome_of(&message);
        self.message = Some(message);
        outcome
      },
      | Err(error) => {
        assert_eq!(error.kind(), SerializationErrorKind::NotSerializable, "{error:?}");
        tagged("Refused")
      },
    };
    self.read = replace(&mut self.wire, tagged("Empty"));
    self.calls += 1;
  }
}

impl Replayed for Harness {
  fn apply(&mut self, action: &str, picks: &Picks<'_>) {
    let tag = |name: &str| picks.get::<Variant>(name).tag;
    match action {
      | "init" => self.restart(),
      | "writeDone" => self.write(&Message::new(Done)),
      | "write" => self.write_failure(&tag("ownClass"), &picks.get("ownCause")),
      | "mutantWriteKeepsCause" => self.write_failure("TestException", &picks.get("ownCause")),
      | "arrive" => self.arrive(&tag("c"), &picks.get("cause"), &tag("defect"), &tag("trace")),
      | "resend" | "mutantResendDropsTrace" => self.resend(),
      | "read" => self.read(),
      | mutant if mutant.starts_with("mutantRead") => self.read(),
      | other => panic!("the driver does not know the action `{other}`"),
    }
  }

  fn observe(&self) -> Value {
    json!({ "state": { "wire": self.wire, "read": self.read, "outcome": self.outcome, "calls": self.calls } })
  }
}

impl Drop for Harness {
  fn drop(&mut self) {
    self.system.terminate();
  }
}

fn config(step: &str) -> Config<RunConfig> {
  Config {
    test_name: format!("remote_throwable {step}"),
    gen_config: RunConfig {
      spec: "specs/interface/remote_throwable_contract.qnt".into(),
      main: None,
      init: Some("init".to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(200),
      max_steps: Some(6),
      seed: "0x2933".to_owned(),
    },
  }
}

fn assert_matches_the_spec(is_cached: bool) {
  let (driver, log) = drive("step", Harness::new());
  let outcome =
    if is_cached { replay_cached(driver, "remote_throwable_contract/step") } else { run_test(driver, config("step")) };
  let actions = log.assert_followed(outcome);
  assert_eq!(actions, ["init", "arrive", "read", "resend", "write", "writeDone"].map(str::to_owned).into());
}

/// Every walk below breaks one rule. The replay must stop at the action that breaks it, and only on
/// what the rule governs.
fn assert_rejects_each_mutant(is_cached: bool) {
  for (step, action, governed) in [
    ("mutantStepReadRefusesStrangers", "mutantReadRefusesStrangers", "state.outcome"),
    ("mutantStepReadBuildsUnbound", "mutantReadBuildsUnbound", "state.outcome"),
    ("mutantStepReadNamesUnbound", "mutantReadNamesUnbound", "state.outcome"),
    ("mutantStepReadDropsCause", "mutantReadDropsCause", "state.outcome"),
    ("mutantStepReadFailsWithCause", "mutantReadFailsWithCause", "state.outcome"),
    ("mutantStepReadReplacesMalformed", "mutantReadReplacesMalformed", "state.outcome"),
    ("mutantStepReadDropsTrace", "mutantReadDropsTrace", "state.outcome"),
    ("mutantStepResendDropsTrace", "mutantResendDropsTrace", "state.wire"),
    ("mutantStepWriteKeepsCause", "mutantWriteKeepsCause", "state.wire"),
  ] {
    let (driver, log) = drive(step, Harness::new());
    let entry_id = format!("remote_throwable_contract/{step}");
    let outcome = if is_cached { replay_cached(driver, &entry_id) } else { run_test(driver, config(step)) };
    log.assert_rejected(outcome, &[action], &[governed]);
  }
}

#[test]
fn failures_follow_the_cached_walks() {
  assert_matches_the_spec(true);
}

#[test]
fn failures_differ_from_each_mutant_in_the_cached_walks() {
  assert_rejects_each_mutant(true);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_throwable_matches_quint_spec() {
  assert_matches_the_spec(is_cache_mode());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_throwable_rejects_each_mutant() {
  assert_rejects_each_mutant(is_cache_mode());
}
