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

//! The specs of `DaemonMsgCreateSerializer`, one module per Pekko spec, and the replay of
//! `specs/interface/remote_daemon_msg_create_contract.qnt` on it (#2931).
//!
//! A [`Node`] is an actor system with an [`ActorFactoryRegistry`] and a [`RemoteDeploymentAllowList`].
//! Messages reach it as bytes, through the `Serialization` of its system.

extern crate fraktor_remote_testkit;

use std::{
  borrow::Cow,
  path::Path,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef, actor_system::ActorSystem, deploy::Deploy, setup::ActorSystemSetup, supervision::ActorError,
    Actor, ActorContext, Props,
  },
  message::Message,
  serialization::{
    setup::{SerializationSetup, SerializerDetails},
    DeserializeContext, SerializableType, SerializableTypes, Serialization, SerializationError, SerializationErrorKind,
    SerializationExtension, SerializationSettings, Serializer, SerializerId, SerializerWithStringManifest,
  },
};
use fraktor_remote_kernel::kernel::{
  control::ProtoWriter,
  serialization::{
    remote_deployment::{ActorFactoryRegistry, DaemonMsgCreate, DaemonMsgCreateSerializer, RemoteDeploymentAllowList},
    ArterySerializationSetup, CompressionLimits,
  },
};
use fraktor_testkit_itf::{cache::CacheVerifier, replay::ItfRunner};
use quint_connect::runner::{run_test, Config, RunConfig};
use serde_json::{json, Value};
use support::{drive, is_cache_mode, replay_cached, start_system, start_system_from, Picks, Replayed};

mod support {
  mod quint_replay;
  mod serializing_system;

  pub(super) use quint_replay::{drive, is_cache_mode, replay_cached, Picks, Replayed};
  pub(super) use serializing_system::{start_system, start_system_from};
}

mod daemon_msg_create {
  mod allow_list_spec;
  mod config_spec;
  mod constructor_arguments_spec;
  mod wire_format_spec;
}

const ALLOWED_ACTOR: &str = "org.apache.pekko.remote.serialization.DaemonMsgCreateSerializerAllowListSpec$AllowedActor";
const NOT_ALLOWED_ACTOR: &str =
  "org.apache.pekko.remote.serialization.DaemonMsgCreateSerializerAllowListSpec$NotAllowedActor";
/// The names that the allow list of the Pekko spec has (line 68).
const ALLOWED_CANONICAL: &str =
  "org.apache.pekko.remote.serialization.DaemonMsgCreateSerializerAllowListSpec.AllowedActor";
const MISSING_ACTOR: &str = "org.apache.pekko.remote.NotOnClasspath";
const LISTED_MISSING_ACTOR: &str = "org.apache.pekko.remote.ListedNotOnClasspath";

struct EmptyActor;

impl Actor for EmptyActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// `MarkerArg` of the Pekko spec.
#[derive(Clone, Debug, PartialEq, Eq)]
struct MarkerArg(String);

impl MarkerArg {
  const CLASS: &'static str = "org.apache.pekko.remote.serialization.DaemonMsgCreateSerializerAllowListSpec$MarkerArg";
}

/// `MarkerArgSerializer` of the Pekko spec: counts how often a constructor argument is read.
struct MarkerArgSerializer(Arc<AtomicUsize>);

impl MarkerArgSerializer {
  const ID: SerializerId = SerializerId::new(987_654);
}

impl Serializer for MarkerArgSerializer {
  fn identifier(&self) -> SerializerId {
    Self::ID
  }

  fn class_name(&self) -> &str {
    "org.apache.pekko.remote.serialization.DaemonMsgCreateSerializerAllowListSpec$MarkerArgSerializer"
  }

  fn include_manifest(&self) -> bool {
    true
  }

  fn as_string_manifest(&self) -> Option<&dyn SerializerWithStringManifest> {
    Some(self)
  }

  fn to_binary(&self, message: &Message) -> Result<Vec<u8>, SerializationError> {
    Ok(message.downcast_ref::<MarkerArg>().expect("a marker").0.clone().into_bytes())
  }

  fn deserialize_binary(
    &self,
    bytes: &[u8],
    _manifest: Option<&SerializableType>,
    cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    self.deserialize_binary_with_manifest(bytes, "", cx)
  }
}

impl SerializerWithStringManifest for MarkerArgSerializer {
  fn manifest(&self, _message: &Message) -> Cow<'static, str> {
    Cow::Borrowed("M")
  }

  fn deserialize_binary_with_manifest(
    &self,
    bytes: &[u8],
    _manifest: &str,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    self.0.fetch_add(1, Ordering::SeqCst);
    Ok(Message::new(MarkerArg(String::from_utf8_lossy(bytes).into_owned())))
  }
}

/// Factories that take any number of [`MarkerArg`]s, for classes nested as those of the Pekko spec are.
fn factories(class_names: &[&str]) -> ActorFactoryRegistry {
  let mut factories = ActorFactoryRegistry::new();
  for class_name in class_names {
    let takes_markers = |args: &[Message]| args.iter().all(Message::is::<MarkerArg>).then(|| Props::new(|| EmptyActor));
    factories.register_nested(*class_name, class_name.replace('$', "."), takes_markers).expect("a free name");
  }
  factories
}

fn markers(count: usize) -> Vec<Message> {
  (0..count).map(|_| Message::new(MarkerArg(String::from("payload")))).collect()
}

struct Node {
  system: ActorSystem,
  serialization: Arc<Serialization>,
  factories: ActorFactoryRegistry,
  /// How many [`MarkerArg`]s this node has read.
  reads: Arc<AtomicUsize>,
}

impl Node {
  fn new(factories: ActorFactoryRegistry, allow_list: RemoteDeploymentAllowList) -> Self {
    Self::with_setup(factories, allow_list, |_| vec![])
  }

  /// A node with more serializers than those of remoting.
  fn with_setup(
    factories: ActorFactoryRegistry,
    allow_list: RemoteDeploymentAllowList,
    more: impl Fn(&mut SerializableTypes) -> Vec<SerializerDetails> + Send + Sync + 'static,
  ) -> Self {
    Self::with_settings(SerializationSettings::default(), factories, allow_list, more)
  }

  /// A node with more serializers, and bindings of its own as in `application.conf`.
  fn with_settings(
    settings: SerializationSettings,
    factories: ActorFactoryRegistry,
    allow_list: RemoteDeploymentAllowList,
    more: impl Fn(&mut SerializableTypes) -> Vec<SerializerDetails> + Send + Sync + 'static,
  ) -> Self {
    let reads = Arc::new(AtomicUsize::new(0));
    let (own_factories, counter) = (factories.clone(), Arc::clone(&reads));
    let system = start_system_from(ActorSystemSetup::empty().with_setup(settings), move |address| {
      let limits = CompressionLimits::default();
      ArterySerializationSetup::with_remote_deployment(limits, Some(address), own_factories, allow_list).then(
        SerializationSetup::new(move |cx| {
          let serializer = Arc::new(MarkerArgSerializer(Arc::clone(&counter)));
          let types = vec![cx.types().register::<MarkerArg>(MarkerArg::CLASS)];
          let mut details = vec![SerializerDetails::new("marker-arg", serializer, types)];
          details.extend(more(cx.types()));
          details
        }),
      )
    });
    let serialization = system.extension(&SerializationExtension).expect("the serialization extension");
    Self { system, serialization, factories, reads }
  }

  fn supervisor(&mut self) -> ActorRef {
    self.system.actor_of_named(Props::new(|| EmptyActor), "supervisor").expect("a free name")
  }

  /// Writes with the serializer that is bound to the message.
  fn write(&self, create: &DaemonMsgCreate) -> Vec<u8> {
    let message = Message::new(create.clone());
    let bound = self.serialization.find_serializer_for(&message).expect("a bound serializer");
    assert_eq!(bound.class_name(), DaemonMsgCreateSerializer::NAME);
    bound.to_binary(&message).expect("serialized bytes")
  }

  fn read(&self, bytes: &[u8]) -> Result<DaemonMsgCreate, SerializationError> {
    let read = self.serialization.deserialize(bytes, DaemonMsgCreateSerializer::DEFAULT_ID, "")?;
    Ok(read.downcast_ref::<DaemonMsgCreate>().expect("a deployment").clone())
  }

  fn round_trip(&self, create: &DaemonMsgCreate) -> DaemonMsgCreate {
    self.read(&self.write(create)).expect("the deployment can be read")
  }

  fn reads(&self) -> usize {
    self.reads.load(Ordering::SeqCst)
  }
}

impl Drop for Node {
  fn drop(&mut self) {
    self.system.terminate();
  }
}

/// `PropsData` with fields of any length.
#[derive(Clone, Default)]
struct WireProps {
  class_name: &'static str,
  args: Vec<Vec<u8>>,
  manifests: Vec<String>,
  serializer_ids: Vec<i32>,
  has_manifest: Vec<bool>,
}

impl WireProps {
  /// The fields with these numbers of entries, for arguments that are markers. A node before 2.4, which
  /// writes no serializer ids, puts the names of classes there.
  fn markers(class_name: &'static str, [args, manifests, ids, has_manifest]: [usize; 4]) -> Self {
    let manifest = if ids == 0 { MarkerArg::CLASS } else { "M" };
    Self {
      class_name,
      args: vec![b"payload".to_vec(); args],
      manifests: vec![manifest.to_owned(); manifests],
      serializer_ids: vec![MarkerArgSerializer::ID.value(); ids],
      has_manifest: vec![true; has_manifest],
    }
  }

  fn encode(&self, deploy: &[u8]) -> Vec<u8> {
    let mut writer = ProtoWriter::new();
    writer.bytes::<2>(deploy);
    writer.bytes::<3>(self.class_name.as_bytes());
    self.args.iter().for_each(|arg| writer.bytes::<4>(arg));
    self.manifests.iter().for_each(|manifest| writer.bytes::<5>(manifest.as_bytes()));
    self.serializer_ids.iter().for_each(|id| writer.varint::<6>(i64::from(*id) as u64));
    self.has_manifest.iter().for_each(|has| writer.varint::<7>(u64::from(*has)));
    writer.finish()
  }
}

/// `DaemonMsgCreateData` for the path `foo`.
fn create_data(props: &[u8], deploy: &[u8], supervisor: &[u8]) -> Vec<u8> {
  let mut writer = ProtoWriter::new();
  writer.bytes::<1>(props);
  writer.bytes::<2>(deploy);
  writer.bytes::<3>(b"foo");
  writer.bytes::<4>(supervisor);
  writer.finish()
}

/// `DeployData` or `ActorRefData` with nothing but its path.
fn path_data(path: &str) -> Vec<u8> {
  let mut writer = ProtoWriter::new();
  writer.bytes::<1>(path.as_bytes());
  writer.finish()
}

/// A deployment whose sender put `props` on the wire by hand.
fn tampered(props: &WireProps) -> Vec<u8> {
  let empty = path_data("");
  create_data(&props.encode(&empty), &empty, &empty)
}

/// A node with the allow list, one without it, and the peer that sends to them.
struct Harness {
  sender: Node,
  receivers: [Node; 2],
  is_allow_list_enabled: bool,
  outcome: &'static str,
  arguments_read: usize,
}

impl Harness {
  fn new() -> Self {
    let receiver = |allow_list| Node::new(factories(&[ALLOWED_ACTOR, NOT_ALLOWED_ACTOR]), allow_list);
    let every_class = [ALLOWED_ACTOR, NOT_ALLOWED_ACTOR, MISSING_ACTOR, LISTED_MISSING_ACTOR];
    Self {
      sender: Node::new(factories(&every_class), RemoteDeploymentAllowList::disabled()),
      receivers: [
        receiver(RemoteDeploymentAllowList::disabled()),
        receiver(RemoteDeploymentAllowList::enabled([ALLOWED_CANONICAL, LISTED_MISSING_ACTOR])),
      ],
      is_allow_list_enabled: false,
      outcome: "Waiting",
      arguments_read: 0,
    }
  }

  fn configure(&mut self, is_allow_list_enabled: bool) {
    self.is_allow_list_enabled = is_allow_list_enabled;
    self.outcome = "Waiting";
    self.arguments_read = 0;
  }

  fn class_name(picks: &Picks<'_>) -> &'static str {
    match picks.get::<Value>("actorClass")["tag"].as_str() {
      | Some("Listed") => ALLOWED_ACTOR,
      | Some("Unlisted") => NOT_ALLOWED_ACTOR,
      | Some("NotOnClasspath") => MISSING_ACTOR,
      | Some("ListedNotOnClasspath") => LISTED_MISSING_ACTOR,
      | other => panic!("the driver does not know the class {other:?}"),
    }
  }

  /// Sends what the serializer of the peer writes.
  fn send(&mut self, class_name: &str, count: usize) {
    let props = self.sender.factories.props(class_name, markers(count)).expect("a class of the peer");
    let create = DaemonMsgCreate::new(props, Deploy::default(), "foo", self.sender.system.dead_letters());
    self.receive(&self.sender.write(&create));
  }

  fn send_tampered(&mut self, class_name: &'static str, lengths: [usize; 4]) {
    self.receive(&tampered(&WireProps::markers(class_name, lengths)));
  }

  fn receive(&mut self, bytes: &[u8]) {
    let receiver = &self.receivers[usize::from(self.is_allow_list_enabled)];
    let before = receiver.reads();
    self.outcome = match receiver.read(bytes) {
      | Ok(_) => "Created",
      | Err(error) => match (error.kind(), error.to_string()) {
        | (SerializationErrorKind::NotSerializable, text) if text.contains("No actor factory") => "ClassNotFound",
        | (SerializationErrorKind::Other, text) if text.contains("which is not allowed") => "NotAllowed",
        | (SerializationErrorKind::NotSerializable, text) if text.contains("same length") => "LengthsDiffer",
        | other => panic!("the spec has no such refusal: {other:?}"),
      },
    };
    self.arguments_read = receiver.reads() - before;
  }
}

impl Replayed for Harness {
  fn apply(&mut self, action: &str, picks: &Picks<'_>) {
    let count = |name: &str| picks.get::<usize>(name);
    match action {
      | "init" => self.configure(false),
      | "configure" => self.configure(picks.get("listEnabled")),
      | "receive" => self.send(Self::class_name(picks), count("count")),
      | "receiveFromAnOldNode" => {
        self.send_tampered(Self::class_name(picks), [count("count"), count("count"), 0, 0]);
      },
      | "receiveTampered" => {
        let lengths = ["args", "manifests", "serializerIds", "hasManifest"].map(count);
        self.send_tampered(Self::class_name(picks), lengths);
      },
      | "mutantIgnoresTheAllowList" | "mutantReadsTheArgumentsFirst" => self.send(NOT_ALLOWED_ACTOR, count("count")),
      | "mutantChecksTheLengthsFirst" => self.send_tampered(NOT_ALLOWED_ACTOR, [1, 1, 2, 1]),
      | "mutantReplacesAnUnknownClass" => self.send(LISTED_MISSING_ACTOR, count("count")),
      | "mutantTrimsTheSerializerIds" => self.send_tampered(ALLOWED_ACTOR, [1, 1, 2, 1]),
      | "mutantTrimsTheManifests" => self.send_tampered(ALLOWED_ACTOR, [1, 2, 0, 0]),
      | other => panic!("the driver does not know the action `{other}`"),
    }
  }

  fn observe(&self) -> Value {
    json!({ "state": {
      "allowListEnabled": self.is_allow_list_enabled,
      "outcome": { "tag": self.outcome, "value": null },
      "argumentsRead": self.arguments_read,
    } })
  }
}

fn config(step: &str) -> Config<RunConfig> {
  Config {
    test_name: format!("remote_daemon_msg_create {step}"),
    gen_config: RunConfig {
      spec: "specs/interface/remote_daemon_msg_create_contract.qnt".into(),
      main: None,
      init: Some("init".to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(30),
      max_steps: Some(10),
      seed: "0x2931".to_owned(),
    },
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn daemon_msg_create_matches_quint_spec() {
  let expected = ["configure", "init", "receive", "receiveFromAnOldNode", "receiveTampered"];
  let (driver, log) = drive("step", Harness::new());
  let outcome = if is_cache_mode() {
    replay_cached(driver, "remote_daemon_msg_create_contract/step")
  } else {
    run_test(driver, config("step"))
  };
  assert_eq!(log.assert_followed(outcome), expected.map(str::to_owned).into());
}

/// Every walk below has one wrong step. The replay must stop at that step, and only on what it governs.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn daemon_msg_create_rejects_each_mutant() {
  let both = ["state.outcome", "state.argumentsRead"].as_slice();
  for (mutant, governed) in [
    ("IgnoresTheAllowList", both),
    ("ReadsTheArgumentsFirst", &["state.argumentsRead"]),
    ("ChecksTheLengthsFirst", &["state.outcome"]),
    ("ReplacesAnUnknownClass", both),
    ("TrimsTheSerializerIds", both),
    ("TrimsTheManifests", both),
  ] {
    let step = format!("mutantStep{mutant}");
    let (driver, log) = drive(&step, Harness::new());
    let entry_id = format!("remote_daemon_msg_create_contract/{step}");
    let outcome = if is_cache_mode() { replay_cached(driver, &entry_id) } else { run_test(driver, config(&step)) };
    let action = format!("mutant{mutant}");
    log.assert_rejected(outcome, &[&action], governed);
    // The runner stops at the first difference, so it leaves the walks behind that one unread.
    for walk in if is_cache_mode() { cached_walks(&entry_id) } else { vec![] } {
      let (driver, log) = drive(&step, Harness::new());
      let outcome = ItfRunner::replay_bytes(&serde_json::to_vec(&walk).expect("JSON"), driver);
      if takes(&walk, &action) {
        log.assert_rejected(outcome, &[&action], governed);
      } else {
        log.assert_followed(outcome);
      }
    }
  }
}

/// The verified walks of a cache entry, each as a trace of its own.
fn cached_walks(entry_id: &str) -> Vec<Value> {
  let root = CacheVerifier::discover_repo_root(Path::new(env!("CARGO_MANIFEST_DIR"))).expect("the repository");
  let bundle =
    CacheVerifier::open(&root).expect("the cache").verify_and_load_trace(entry_id).expect("a verified entry");
  let bundle: Value = serde_json::from_slice(&bundle).expect("JSON");
  let walks = bundle["traces"].as_array().expect("a bundle of walks");
  assert!(!walks.is_empty(), "`{entry_id}` has no walks");
  walks.clone()
}

/// Whether a walk takes `action` at some step.
fn takes(walk: &Value, action: &str) -> bool {
  walk["states"].as_array().expect("the states of a walk").iter().any(|state| state["mbt::actionTaken"] == action)
}
