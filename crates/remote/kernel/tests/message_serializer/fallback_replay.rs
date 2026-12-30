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
//! `ArterySerializationSetup` gives to an actor system (#3578), and on the failures that
//! `MiscMessageSerializer` writes and reads with them (#3627).

use std::sync::Arc;

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    error::{ActorInitializationError, ActorKilledError, InvalidActorNameError, InvalidMessageError},
    supervision::Throwable,
    Identify, Status,
  },
  dispatch::SystemMessage,
  message::Message,
  pattern::StatusReply,
  routing::{AskTimeoutError, TimeoutError},
  serialization::{Serialization, SerializationErrorKind, SerializationExtension, SerializationSettings},
};
use fraktor_remote_kernel::kernel::{
  control::ProtoWriter,
  serialization::{
    artery::{ArteryHeartbeatRsp, Flush, FlushAck},
    protobuf::ProtobufTypeRegistry,
    JavaOptional, MiscMessageSerializer, ThrowableNotSerializableError,
  },
};
use quint_connect::runner::{run_test, Config, RunConfig};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::support::{
  drive, failure_setup, is_cache_mode, replay_cached, start_system_with, Picks, Replayed, UnboundError,
};

const TEXT: &str = "the text of the failure";
const ARTERY_ROW: &str = "org.apache.pekko.remote.artery.ArteryMessage";
const SERIALIZABLE_ROW: &str = "java.io.Serializable";
const THROWABLE_ROW: &str = "java.lang.Throwable";
const REPLACEMENT: &str = "org.apache.pekko.remote.serialization.ThrowableNotSerializableException";
/// The rows of the failures but the replacement. `AskTimeoutException` has the row of its superclass.
const FAILURE_ROWS: [&str; 5] = [
  "org.apache.pekko.actor.ActorInitializationException",
  "org.apache.pekko.actor.ActorKilledException",
  "org.apache.pekko.actor.InvalidActorNameException",
  "org.apache.pekko.actor.InvalidMessageException",
  "java.util.concurrent.TimeoutException",
];
/// The rows of the other classes of the spec.
const OTHER_ROWS: [&str; 7] = [
  REPLACEMENT,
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
    | "StatusReply" => Message::new(StatusReply::success(Message::new("done".to_owned()))),
    | "ActorInitializationException" => Message::new(ActorInitializationError::from_parts(None, text(), None)),
    | "ActorKilledException" => Message::new(ActorKilledError::new(text())),
    | "InvalidActorNameException" => Message::new(InvalidActorNameError::invalid_name(text())),
    | "InvalidMessageException" => Message::new(InvalidMessageError::new(text())),
    | "TimeoutException" => Message::new(TimeoutError::new(TEXT)),
    | "AskTimeoutException" => Message::new(AskTimeoutError::new(TEXT)),
    | "ThrowableNotSerializableException" => Message::new(ThrowableNotSerializableError::new(TEXT, REPLACEMENT)),
    | "IllegalStateException" => Message::new(UnboundError::new(text())),
    | other => panic!("the spec has no class `{other}`"),
  }
}

fn text() -> String {
  TEXT.to_owned()
}

/// The name that a failure of the spec has on the wire.
fn class_name(failure: &str) -> &'static str {
  match failure {
    | "ActorInitializationException" => FAILURE_ROWS[0],
    | "ActorKilledException" => FAILURE_ROWS[1],
    | "InvalidActorNameException" => FAILURE_ROWS[2],
    | "InvalidMessageException" => FAILURE_ROWS[3],
    | "TimeoutException" => FAILURE_ROWS[4],
    | "AskTimeoutException" => "org.apache.pekko.pattern.AskTimeoutException",
    | "ThrowableNotSerializableException" => REPLACEMENT,
    | "IllegalStateException" => UnboundError::NAME,
    | other => panic!("the spec has no failure `{other}`"),
  }
}

/// A `Status.Failure` with a failure of the spec.
fn status_failure(failure: &str) -> Status {
  match failure {
    | "ActorInitializationException" => Status::failure(ActorInitializationError::from_parts(None, text(), None)),
    | "ActorKilledException" => Status::failure(ActorKilledError::new(text())),
    | "InvalidActorNameException" => Status::failure(InvalidActorNameError::invalid_name(text())),
    | "InvalidMessageException" => Status::failure(InvalidMessageError::new(text())),
    | "TimeoutException" => Status::failure(TimeoutError::new(TEXT)),
    | "AskTimeoutException" => Status::failure(AskTimeoutError::new(TEXT)),
    | "ThrowableNotSerializableException" => Status::failure(ThrowableNotSerializableError::new(TEXT, REPLACEMENT)),
    | "IllegalStateException" => Status::failure(UnboundError::new(text())),
    | other => panic!("the spec has no failure `{other}`"),
  }
}

/// The class of the spec that the failure of a received `Status.Failure` has. A replacement tells of `sent`.
fn arrived_class(status: &Status, sent: &str) -> &'static str {
  let cause = status.cause().expect("a failure");
  if let Some(replacement) = cause.downcast_ref::<ThrowableNotSerializableError>() {
    assert_eq!((replacement.original_message(), replacement.original_class_name()), (TEXT, class_name(sent)));
    return "ThrowableNotSerializableException";
  }
  assert_eq!(cause.to_string(), TEXT);
  if cause.is::<ActorInitializationError>() {
    "ActorInitializationException"
  } else if cause.is::<ActorKilledError>() {
    "ActorKilledException"
  } else if cause.is::<InvalidActorNameError>() {
    "InvalidActorNameException"
  } else if cause.is::<InvalidMessageError>() {
    "InvalidMessageException"
  } else if cause.is::<TimeoutError>() {
    "TimeoutException"
  } else if cause.is::<AskTimeoutError>() {
    "AskTimeoutException"
  } else {
    assert!(cause.is::<UnboundError>(), "{cause:?}");
    "IllegalStateException"
  }
}

/// Whether a failure that was rebuilt has the type of the failure that was sent.
fn is_rebuilt(message: &Message, failure: &str) -> bool {
  fn is<E: Throwable + 'static>(message: &Message) -> bool {
    message.downcast_ref::<E>().is_some_and(|error| error.to_string() == TEXT)
  }
  match failure {
    | "ActorKilledException" => is::<ActorKilledError>(message),
    | "InvalidActorNameException" => is::<InvalidActorNameError>(message),
    | "InvalidMessageException" => is::<InvalidMessageError>(message),
    | "TimeoutException" => is::<TimeoutError>(message),
    | "AskTimeoutException" => is::<AskTimeoutError>(message),
    | "IllegalStateException" => is::<UnboundError>(message),
    | other => panic!("`{other}` has no constructor for a text"),
  }
}

/// `ContainerFormats.Throwable` as a peer writes it.
fn failure_bytes(failure: &str) -> Vec<u8> {
  let mut writer = ProtoWriter::new();
  writer.bytes::<1>(class_name(failure).as_bytes());
  writer.bytes::<2>(TEXT.as_bytes());
  writer.finish()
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
  start_system_with(failure_setup().with_setup(registry).with_setup(settings))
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
    self.answer = self.found_for(&message(class));
    if class == "StatusReply" {
      // The spec has one class, as Pekko does. The acknowledgement has a Rust type of its own.
      assert_eq!(self.found_for(&Message::new(StatusReply::ack())), self.answer);
    }
  }

  fn found_for(&self, message: &Message) -> Value {
    match self.serialization.find_serializer_for(message) {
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
    }
  }

  /// Sends a `Status.Failure` through its bytes. Its serializer is asked by its identifier, because the settings
  /// may bind `Status` to another one.
  fn enclose(&mut self, failure: &str) {
    let misc = self.serialization.serializer_by_identity(MiscMessageSerializer::DEFAULT_ID).expect("pekko-misc");
    self.answer = match misc.to_binary(&Message::new(status_failure(failure))) {
      | Ok(bytes) => {
        let read = self.serialization.deserialize(&bytes, MiscMessageSerializer::DEFAULT_ID, "E").expect("a Status");
        let status = read.downcast_ref::<Status>().expect("a Status");
        json!({ "tag": "Arrives", "value": variant(arrived_class(status, failure)) })
      },
      | Err(error) => match error.kind() {
        | SerializationErrorKind::NotSerializable => variant("NotSerializable"),
        // The Java serializer, and the one for byte arrays.
        | SerializationErrorKind::JavaSerializationDisabled | SerializationErrorKind::IllegalArgument => {
          variant("Refused")
        },
        | other => panic!("no error of the spec: {other:?}"),
      },
    };
  }

  fn receive(&mut self, failure: &str) {
    let bytes = failure_bytes(failure);
    let read = self.serialization.deserialize(&bytes, MiscMessageSerializer::DEFAULT_ID, "F").expect("a failure");
    self.answer = match read.downcast_ref::<ThrowableNotSerializableError>() {
      | Some(replacement) => {
        assert_eq!(replacement.original_message(), TEXT);
        let name = match replacement.original_class_name() {
          | "unknown" => "UnknownName",
          | name => {
            assert_eq!(name, class_name(failure));
            "ItsName"
          },
        };
        json!({ "tag": "Replaced", "value": variant(name) })
      },
      | None => {
        assert!(is_rebuilt(&read, failure), "{read:?}");
        variant("Rebuilt")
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
        let settings = with_row(settings, THROWABLE_ROW, &tag("throwable"));
        let with_rows = |settings, rows: &[&str], setting: &str| {
          rows.iter().fold(settings, |settings, row| with_row(settings, row, setting))
        };
        let settings = with_rows(settings, &FAILURE_ROWS, &tag("failures"));
        *self = Self::new(with_rows(settings, &OTHER_ROWS, &tag("others")));
      },
      | "lookup"
      | "mutantNoneEndsTheSearch"
      | "mutantNoneEndsTheSearchOfOthers"
      | "mutantEveryClassFallsBack"
      | "mutantNoneKeepsTheRow"
      | "mutantSupertypeFirst"
      | "mutantSerializableTakesFailures"
      | "mutantThrowableHasNoRow" => self.look_up(&tag("class")),
      | "enclose" | "mutantJavaWritesFailures" | "mutantUnboundIsReplaced" => self.enclose(&tag("failure")),
      | "receive" | "mutantJavaIsAnySerializer" | "mutantUnboundHasNoName" => self.receive(&tag("failure")),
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
      max_samples: Some(100),
      max_steps: Some(5),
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
  assert_eq!(log.assert_followed(outcome), ["enclose", "init", "lookup", "receive"].map(str::to_owned).into());
}

/// Every walk below breaks one rule. The replay must stop at the action that breaks it, on the answer.
fn assert_rejects_each_mutant(is_cached: bool) {
  for (step, action) in [
    ("mutantStepNoneEndsTheSearch", "mutantNoneEndsTheSearch"),
    ("mutantStepNoneEndsTheSearchOfOthers", "mutantNoneEndsTheSearchOfOthers"),
    ("mutantStepEveryClassFallsBack", "mutantEveryClassFallsBack"),
    ("mutantStepNoneKeepsTheRow", "mutantNoneKeepsTheRow"),
    ("mutantStepSupertypeFirst", "mutantSupertypeFirst"),
    ("mutantStepSerializableTakesFailures", "mutantSerializableTakesFailures"),
    ("mutantStepThrowableHasNoRow", "mutantThrowableHasNoRow"),
    ("mutantStepJavaWritesFailures", "mutantJavaWritesFailures"),
    ("mutantStepUnboundIsReplaced", "mutantUnboundIsReplaced"),
    ("mutantStepJavaIsAnySerializer", "mutantJavaIsAnySerializer"),
    ("mutantStepUnboundHasNoName", "mutantUnboundHasNoName"),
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
