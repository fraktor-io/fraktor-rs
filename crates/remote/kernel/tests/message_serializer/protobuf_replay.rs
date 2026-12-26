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

//! Replay of `specs/interface/remote_protobuf_serializer_contract.qnt` on the real [`ProtobufSerializer`],
//! which the serialization of an actor system calls (#2932).

use std::{
  collections::BTreeSet,
  sync::{Arc, Mutex},
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    logging::{LogMarker, Warning},
    setup::ActorSystemSetup,
  },
  event::EventClass,
  message::Message,
  serialization::{
    setup::SerializationSetup, Serialization, SerializationError, SerializationErrorKind, SerializationExtension,
    SerializationSettings,
  },
};
use fraktor_remote_kernel::kernel::serialization::protobuf::{ProtobufSerializer, ProtobufTypeRegistry};
use quint_connect::runner::{run_test, Config, RunConfig};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::support::{drive, is_cache_mode, replay_cached, start_system_with, Picks, Replayed};

/// The classes of the spec that are messages, each a type of its own.
struct Class<const PLACE: usize>;

const GENERATED: &str = ProtobufTypeRegistry::GENERATED_MESSAGE;
const PARSER_BUG: &str = "parse-user-bug";
const WRITER_BUG: &str = "serialize-user-bug";
/// What the bytes of a written message say.
const WRITTEN: &[u8] = b"written";

/// A value of a sum type of the spec.
#[derive(Debug, Deserialize)]
struct Variant {
  tag: String,
  /// The class of a `Named` manifest.
  value: Value,
}

impl Variant {
  fn manifest(&self) -> &str {
    match self.tag.as_str() {
      | "NoManifest" => "",
      | "UnknownName" => "UnknownName",
      | "Named" => class_of(self.value["tag"].as_str().expect("a class")),
      | other => panic!("unknown manifest `{other}`"),
    }
  }
}

/// The name that a class of the spec has in the system under test.
fn class_of(name: &str) -> &str {
  match name {
    | "GeneratedMessage" => GENERATED,
    | "Text" => "java.lang.String",
    | other => other,
  }
}

/// The name that the spec has for a class.
fn name_in_spec(class: &str) -> &str {
  match class {
    | GENERATED => "GeneratedMessage",
    | "java.lang.String" => "Text",
    | other => other,
  }
}

fn outcome(tag: &str, class: Option<&str>) -> Value {
  let class = class.map(|class| json!({ "tag": name_in_spec(class), "value": null }));
  json!({ "tag": tag, "value": class })
}

/// The classes whose parser has got bytes.
type Parsed = Arc<Mutex<BTreeSet<&'static str>>>;

fn with_class<const PLACE: usize>(
  registry: ProtobufTypeRegistry,
  name: &'static str,
  parents: &[&str],
  parsed: &Parsed,
) -> ProtobufTypeRegistry {
  let (parsed, fails) = (Arc::clone(parsed), name == "ThrowingParseMessage");
  registry.with_type(
    name,
    parents,
    move |_: &Class<PLACE>| if fails { Err(WRITER_BUG) } else { Ok(WRITTEN.to_vec()) },
    move |bytes| {
      assert!(bytes.is_empty() || bytes == WRITTEN, "the parser gets the bytes of the message");
      parsed.lock().expect("parsed").insert(name);
      if fails {
        Err(PARSER_BUG)
      } else {
        Ok(Class::<PLACE>)
      }
    },
  )
}

fn registry(parsed: &Parsed) -> ProtobufTypeRegistry {
  let registry = ProtobufTypeRegistry::default();
  let registry = with_class::<0>(registry, "MyMessage", &[GENERATED], parsed);
  let registry = with_class::<1>(registry, "AnotherMessage", &[], parsed);
  let registry = with_class::<2>(registry, "AnotherMessage2", &["AnotherInterface"], parsed);
  let registry = with_class::<3>(registry, "ThrowingParseMessage", &[], parsed);
  let registry = with_class::<4>(registry, "MaliciousMessage", &[], parsed);
  let registry = with_class::<5>(registry, "NestedMessage", &["AnotherMessage2"], parsed);
  let registry = with_class::<6>(registry, "LegacyMessage", &["LegacyBase"], parsed);
  registry.with_allowed_classes([GENERATED, "AnotherMessage", "AnotherInterface", "ThrowingParseMessage"])
}

/// The message of a class of the spec. `Text` stands for a message that has no Protobuf writer.
fn message(class: &str) -> Message {
  match class {
    | "MyMessage" => Message::new(Class::<0>),
    | "AnotherMessage" => Message::new(Class::<1>),
    | "AnotherMessage2" => Message::new(Class::<2>),
    | "ThrowingParseMessage" => Message::new(Class::<3>),
    | "MaliciousMessage" => Message::new(Class::<4>),
    | "NestedMessage" => Message::new(Class::<5>),
    | "LegacyMessage" => Message::new(Class::<6>),
    | "java.lang.String" => Message::new("text".to_owned()),
    | other => panic!("`{other}` is no message"),
  }
}

fn start(parsed: &Parsed) -> ActorSystem {
  // The rest of the classes: two that no one registers as messages, and the binding of `LegacyRoot`.
  let classes = SerializationSetup::new(|cx| {
    let types = cx.types();
    types.register_abstract("Runnable");
    types.register_abstract("LegacyRoot");
    types.declare_subclass("LegacyBase", "LegacyRoot");
    Vec::new()
  });
  let bindings = SerializationSettings::default().with_binding("LegacyRoot", "proto");
  let setup = ActorSystemSetup::empty().with_setup(registry(parsed)).with_setup(classes).with_setup(bindings);
  start_system_with(setup)
}

struct Harness {
  system: ActorSystem,
  serialization: Arc<Serialization>,
  outcome: Value,
  parsed: Parsed,
  warnings: Arc<Mutex<usize>>,
  calls: usize,
}

impl Harness {
  fn new() -> Self {
    let parsed = Parsed::default();
    let mut system = start(&parsed);
    let serialization = system.extension(&SerializationExtension).expect("the serialization extension");
    let warnings = Arc::new(Mutex::new(0));
    let counted = Arc::clone(&warnings);
    let subscriber = system.function_ref("securityWarnings", move |_, message: Message| {
      let warning = message.downcast_ref::<Warning>().expect("a warning");
      assert_eq!(warning.marker(), Some(&LogMarker::security()));
      *counted.lock().expect("warnings") += 1;
    });
    system.event_stream().subscribe(Some(subscriber), EventClass::of::<Warning>());
    system.run_until_idle();
    Self { system, serialization, outcome: outcome("Idle", None), parsed, warnings, calls: 0 }
  }

  /// Another system for each walk: a class that was admitted once is not checked again.
  fn restart(&mut self) {
    self.system.terminate();
    *self = Self::new();
  }

  fn write(&mut self, class: &str) {
    let id = ProtobufSerializer::DEFAULT_ID;
    let serializer = self.serialization.serializer_by_identity(id).expect("the serializer of id 2");
    let message = message(class);
    let manifest = serializer.as_string_manifest().expect("a manifest").try_manifest(&message);
    self.outcome = match serializer.to_binary(&message) {
      | Ok(bytes) => {
        assert_eq!(bytes, WRITTEN);
        outcome("Written", Some(&manifest.expect("a manifest for the written message")))
      },
      | Err(error) if is(&error, SerializationErrorKind::Other, WRITER_BUG) => outcome("WriterFailed", Some(class)),
      | Err(error) => {
        assert!(is(&error, SerializationErrorKind::IllegalArgument, "No protobuf writer"), "{error:?}");
        assert_eq!(manifest, Err(error));
        outcome("WriterMissing", Some(class))
      },
    };
    self.calls += 1;
  }

  fn read(&mut self, manifest: &str) {
    use SerializationErrorKind::{IllegalArgument, NotSerializable, Other};
    let bytes = if self.outcome == outcome("Written", Some(manifest)) { WRITTEN } else { &[] };
    self.outcome = match self.serialization.deserialize(bytes, ProtobufSerializer::DEFAULT_ID, manifest) {
      | Ok(read) => {
        assert_eq!(read.payload_type_name(), message(manifest).payload_type_name());
        outcome("Parsed", Some(manifest))
      },
      | Err(error) if is(&error, NotSerializable, "Cannot find manifest class") => outcome("ClassNotFound", None),
      | Err(error) if is(&error, IllegalArgument, "Need a protobuf message class") => outcome("ManifestMissing", None),
      | Err(error) if is(&error, IllegalArgument, "allow list") => outcome("Refused", Some(manifest)),
      | Err(error) if is(&error, IllegalArgument, "No protobuf parser") => outcome("ParserMissing", Some(manifest)),
      | Err(error) if is(&error, Other, PARSER_BUG) => outcome("ParserFailed", Some(manifest)),
      | Err(error) => panic!("no outcome of the spec: {error:?}"),
    };
    self.calls += 1;
  }
}

fn is(error: &SerializationError, kind: SerializationErrorKind, text: &str) -> bool {
  error.kind() == kind && error.message().contains(text)
}

impl Replayed for Harness {
  fn apply(&mut self, action: &str, picks: &Picks<'_>) {
    let class = || picks.get::<Variant>("c").tag;
    match action {
      | "init" => self.restart(),
      | "write" | "mutantWriteChecksAllowList" => self.write(class_of(&class())),
      | "read" => self.read(picks.get::<Variant>("manifest").manifest()),
      | mutant if mutant.starts_with("mutantRead") => self.read(class_of(&class())),
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.system.run_until_idle();
  }

  fn observe(&self) -> Value {
    let parsed = self.parsed.lock().expect("parsed");
    json!({ "state": {
      "outcome": self.outcome,
      "parsed": parsed.iter().map(|class| json!({ "tag": class, "value": null })).collect::<Vec<_>>(),
      "warnings": *self.warnings.lock().expect("warnings"),
      "calls": self.calls,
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
    test_name: format!("remote_protobuf_serializer {step}"),
    gen_config: RunConfig {
      spec: "specs/interface/remote_protobuf_serializer_contract.qnt".into(),
      main: None,
      init: Some("init".to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(100),
      max_steps: Some(6),
      seed: "0x2932".to_owned(),
    },
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_protobuf_serializer_matches_quint_spec() {
  let (driver, log) = drive("step", Harness::new());
  let outcome = if is_cache_mode() {
    replay_cached(driver, "remote_protobuf_serializer_contract/step")
  } else {
    run_test(driver, config("step"))
  };
  assert_eq!(log.assert_followed(outcome), ["init", "read", "write"].map(str::to_owned).into());
}

/// Every walk below breaks one rule. The replay must stop at the action that breaks it, and only on
/// what the rule governs.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_protobuf_serializer_rejects_each_mutant() {
  let admission = ["state.outcome", "state.parsed", "state.warnings"].as_slice();
  for (step, action, governed) in [
    ("mutantStepReadWithoutAllowList", "mutantReadWithoutAllowList", admission),
    ("mutantStepReadListedAncestor", "mutantReadListedAncestor", admission),
    ("mutantStepReadIgnoresParents", "mutantReadIgnoresParents", admission),
    ("mutantStepReadIgnoresBindings", "mutantReadIgnoresBindings", admission),
    ("mutantStepReadRefusesSilently", "mutantReadRefusesSilently", &["state.warnings"]),
    ("mutantStepWriteChecksAllowList", "mutantWriteChecksAllowList", &["state.outcome", "state.warnings"]),
  ] {
    let (driver, log) = drive(step, Harness::new());
    let entry_id = format!("remote_protobuf_serializer_contract/{step}");
    let outcome = if is_cache_mode() { replay_cached(driver, &entry_id) } else { run_test(driver, config(step)) };
    log.assert_rejected(outcome, &[action], governed);
  }
}
