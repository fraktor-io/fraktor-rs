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

//! The scenarios of `MiscMessageSerializerSpec.scala:95-151`, and the types and the configuration that they need
//! (`:41-88`).

use std::{
  collections::BTreeMap,
  error::Error,
  fmt::{Debug, Display, Formatter, Result as FmtResult},
  sync::Arc,
  time::Duration,
};

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    deploy::{DefaultResizer, DeploymentValue, LocalScope},
    setup::ActorSystemSetup,
    supervision::{ActorError, StackTraceElement, Throwable},
    ActorIdentity, Identify, Kill, PoisonPill, Status,
  },
  message::Message,
  pattern::{ErrorMessage, StatusReply, StatusReplyAck},
  routing::{
    router_config::{FromConfig, PoolKind, RouterConfig},
    AskTimeoutError, TimeoutError,
  },
  serialization::{
    setup::SerializationSetup, DeserializeContext, SerializableType, SerializationError, SerializationSettings,
    Serializer, SerializerId,
  },
  Done,
};
use fraktor_remote_kernel::kernel::{
  control::UniqueAddress,
  remote_deployer::RemoteScope,
  remote_watcher::heartbeat_message::{RemoteWatcherHeartbeat, RemoteWatcherHeartbeatRsp},
  routing::RemoteRouterConfig,
  serialization::{
    remote_deployment::Config, throwable::ThrowableTypeRegistry, JavaOptional, ThrowableNotSerializableError,
  },
};
use fraktor_stream_kernel::kernel::traversal::NotUsed;

use crate::support::BoundError;

const JAVA_SERIALIZABLE: &str = "org.apache.pekko.testkit.JavaSerializable";

/// `TestExceptionNoStack`, a subclass of `TestException` that records no stack trace.
#[derive(Debug, Clone)]
struct NoStackError(BoundError);

impl NoStackError {
  const NAME: &'static str = "org.apache.pekko.remote.serialization.MiscMessageSerializerSpec$TestExceptionNoStack";

  fn new(text: String) -> Self {
    Self(BoundError::new(text))
  }
}

impl Display for NoStackError {
  fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
    Display::fmt(&self.0, formatter)
  }
}

impl Error for NoStackError {}

impl Throwable for NoStackError {
  fn stack_trace(&self) -> &[StackTraceElement] {
    self.0.stack_trace()
  }

  fn set_stack_trace(&mut self, stack_trace: Vec<StackTraceElement>) {
    self.0.set_stack_trace(stack_trace);
  }
}

/// `OtherException`, which is a `JavaSerializable`. Its `equals` compares the message alone.
#[derive(Debug, Clone, PartialEq)]
struct OtherError(String);

impl OtherError {
  const NAME: &'static str = "org.apache.pekko.remote.serialization.MiscMessageSerializerSpec$OtherException";
}

impl Display for OtherError {
  fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
    formatter.write_str(&self.0)
  }
}

impl Error for OtherError {}

impl Throwable for OtherError {
  fn stack_trace(&self) -> &[StackTraceElement] {
    &[]
  }

  fn set_stack_trace(&mut self, _stack_trace: Vec<StackTraceElement>) {}
}

/// Stands for the serializer that the test kit binds to `JavaSerializable`
/// (`testkit/src/main/resources/reference.conf:36-49`).
///
/// It has the name, the identifier and the missing manifest of the original, and writes the text of an
/// [`OtherError`] where the original writes a Java object stream.
struct TestJavaSerializer;

impl TestJavaSerializer {
  const NAME: &'static str = "org.apache.pekko.testkit.TestJavaSerializer";
}

impl Serializer for TestJavaSerializer {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(23)
  }

  fn class_name(&self) -> &str {
    Self::NAME
  }

  fn include_manifest(&self) -> bool {
    false
  }

  fn to_binary(&self, message: &Message) -> Result<Vec<u8>, SerializationError> {
    Ok(message.downcast_ref::<OtherError>().expect("the only JavaSerializable").0.clone().into_bytes())
  }

  fn deserialize_binary(
    &self,
    bytes: &[u8],
    _manifest: Option<&SerializableType>,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Ok(Message::new(OtherError(String::from_utf8(bytes.to_vec()).expect("a text"))))
  }
}

/// The configuration of `MiscMessageSerializerSpec.scala:41-50`, and the `JavaSerializable` of the test kit.
pub(super) fn setup() -> ActorSystemSetup {
  let registry = ThrowableTypeRegistry::default()
    .with_caused_type(BoundError::NAME, &[], BoundError::new, BoundError::caused)
    .with_type(NoStackError::NAME, &[BoundError::NAME], NoStackError::new)
    .with_type(OtherError::NAME, &[JAVA_SERIALIZABLE], OtherError);
  let factories = SerializationSetup::new(|_| Vec::new())
    .with_named_factory(TestJavaSerializer::NAME, |_| Arc::new(TestJavaSerializer));
  let settings = SerializationSettings::default()
    .with_serializer("java-test", TestJavaSerializer::NAME)
    .with_binding(JAVA_SERIALIZABLE, "java-test")
    .with_binding(BoundError::NAME, "pekko-misc");
  ActorSystemSetup::empty().with_setup(registry).with_setup(factories).with_setup(settings)
}

type SameContent = dyn Fn(&Message, &Message);

/// A message that must come back as it was sent.
pub(super) struct Scenario {
  pub(super) name: &'static str,
  pub(super) item: Message,
  assert_same: Box<SameContent>,
}

impl Scenario {
  /// Asserts that `read` has the type and the content of the item.
  pub(super) fn assert_read_back(&self, read: &Message) {
    (self.assert_same)(read, &self.item);
  }
}

/// A scenario whose messages are the same when their type and `content` are.
fn compared<T, V>(name: &'static str, item: T, content: fn(&T) -> V) -> Scenario
where
  T: Send + Sync + 'static,
  V: Debug + PartialEq + 'static,
{
  let content_of =
    move |message: &Message| content(message.downcast_ref::<T>().unwrap_or_else(|| panic!("{name}: another type")));
  let assert_same = move |read: &Message, sent: &Message| assert_eq!(content_of(read), content_of(sent), "{name}");
  Scenario { name, item: Message::new(item), assert_same: Box::new(assert_same) }
}

/// A scenario whose messages have an equality of their own.
fn equal<T: Clone + Debug + PartialEq + Send + Sync + 'static>(name: &'static str, item: T) -> Scenario {
  compared(name, item, T::clone)
}

/// A scenario of an exception. The original compares its class and its message (`:199-203`).
fn exception<T: Throwable + Send + Sync + 'static>(name: &'static str, item: T) -> Scenario {
  compared(name, item, content_of_exception::<T>)
}

type ExceptionContent = (String, Option<String>, Vec<StackTraceElement>);

/// The message, the cause and the stack trace, which `TestException.equals` compares (`:55-63`).
fn content_of_exception<T: Throwable>(error: &T) -> ExceptionContent {
  (error.to_string(), error.source().map(ToString::to_string), error.stack_trace().to_vec())
}

/// A `TestException` with a stack trace, as every one has that the JVM makes.
fn test_exception(text: &str) -> BoundError {
  with_stack_trace(BoundError::new(text.to_owned()))
}

fn with_stack_trace(mut error: BoundError) -> BoundError {
  let file = Some("MiscMessageSerializerSpec.scala".to_owned());
  error.set_stack_trace(vec![StackTraceElement::new("MiscMessageSerializerSpec", "new", file, 100)]);
  error
}

fn string(text: &str) -> String {
  text.to_owned()
}

fn text(message: &Message) -> String {
  message.downcast_ref::<String>().expect("a text").clone()
}

fn text_in_option(option: &Option<Message>) -> Option<String> {
  option.as_ref().map(text)
}

fn cause_of<T: Error + Clone + 'static>(cause: Option<&(dyn Error + Send + Sync + 'static)>) -> T {
  cause.expect("a failure").downcast_ref::<T>().expect("the type is kept").clone()
}

fn success_of(reply: &StatusReply) -> &Message {
  reply.get_value().expect("a success")
}

fn object<const N: usize>(fields: [(&str, DeploymentValue); N]) -> BTreeMap<String, DeploymentValue> {
  fields.map(|(key, value)| (key.to_owned(), value)).into()
}

/// The configuration of the original (`:41-50`, `PekkoSpec.scala:39-57`). An actor system has typed settings here and
/// no `Config`, so the scenario writes the values out.
fn system_config() -> Config {
  let number = |digits: &str| DeploymentValue::Number(digits.to_owned());
  let pool =
    [("parallelism-min", number("8")), ("parallelism-factor", number("2.0")), ("parallelism-max", number("8"))];
  let dispatcher =
    [("executor", "fork-join-executor".into()), ("fork-join-executor", DeploymentValue::Object(object(pool)))];
  let actor = [
    ("default-dispatcher", DeploymentValue::Object(object(dispatcher))),
    ("serialization-bindings", DeploymentValue::Object(object([(BoundError::NAME, "pekko-misc".into())]))),
  ];
  let pekko = [
    ("loggers", DeploymentValue::List(vec!["org.apache.pekko.testkit.TestEventListener".into()])),
    ("loglevel", "WARNING".into()),
    ("stdout-loglevel", "WARNING".into()),
    ("actor", DeploymentValue::Object(object(actor))),
  ];
  Config::new(object([("pekko", DeploymentValue::Object(object(pekko)))]))
}

/// The messages of the original in its order (`:95-151`), with `reference` for its actor `hello`, and `test_actor`.
pub(super) fn scenarios(reference: ActorRef, test_actor: ActorRef) -> Vec<Scenario> {
  let mut scenarios = messages_of_the_actor_module(reference, test_actor);
  scenarios.extend(messages_without_actors());
  scenarios.extend(routers());
  scenarios.extend(status_replies());
  scenarios
}

/// Lines 95-118.
fn messages_of_the_actor_module(reference: ActorRef, test_actor: ActorRef) -> Vec<Scenario> {
  let caused = BoundError::caused(string("err3"), ActorError::from(test_exception("cause")));
  let not_serializable = ThrowableNotSerializableError::new("orgErr", "java.lang.IllegalStateException");
  let identity = |identity: &ActorIdentity| (text(identity.correlation_id()), identity.actor_ref().cloned());
  let option_in_identify =
    |identify: &Identify| text_in_option(identify.message_id().downcast_ref::<Option<Message>>().expect("an Option"));
  vec![
    compared("Identify", Identify::new(string("some-message")), |identify| text(identify.message_id())),
    compared("Identify with None", Identify::new(None::<Message>), option_in_identify),
    compared("Identify with Some", Identify::new(Some(Message::new(string("value")))), option_in_identify),
    compared("ActorIdentity without actor ref", ActorIdentity::new(string("some-message"), None), identity),
    compared("ActorIdentity with actor ref", ActorIdentity::new(string("some-message"), Some(test_actor)), identity),
    exception("TestException", test_exception("err")),
    exception("TestExceptionNoStack", NoStackError::new(string("err2"))),
    exception("TestException with cause", with_stack_trace(caused)),
    exception("TimeoutException", TimeoutError::new("err")),
    exception("AskTimeoutException", AskTimeoutError::new("err")),
    equal("ThrowableNotSerializableException", not_serializable),
    compared("Status.Success", Status::success(string("value")), |status| status.value().map(text)),
    compared("Status.Failure", Status::failure(test_exception("err")), |status| {
      content_of_exception(&cause_of::<BoundError>(status.cause()))
    }),
    compared("Status.Failure JavaSer", Status::failure(OtherError(string("exc"))), |status| {
      cause_of::<OtherError>(status.cause())
    }),
    equal("ActorRef", reference),
    compared("Some", Some(Message::new(string("value"))), text_in_option),
    compared("None", None::<Message>, text_in_option),
    compared(
      "Optional.present",
      JavaOptional::of(Message::new(string("value2"))).expect("a value"),
      |optional: &JavaOptional| optional.get().map(text),
    ),
    compared("Optional.empty", JavaOptional::empty(), |optional| optional.get().map(text)),
    equal("Kill", Kill),
    equal("PoisonPill", PoisonPill),
  ]
}

/// Lines 119-129.
fn messages_without_actors() -> Vec<Scenario> {
  let address = Address::with_host_port("pekko", "system", "host", 1337);
  vec![
    equal("RemoteWatcher.Heartbeat", RemoteWatcherHeartbeat),
    equal("RemoteWatcher.HertbeatRsp", RemoteWatcherHeartbeatRsp::new(65_537)),
    equal("Done", Done),
    equal("NotUsed", NotUsed),
    equal("Address", address.clone()),
    equal("UniqueAddress", UniqueAddress::new(address, 82_751)),
    equal("LocalScope", LocalScope),
    equal("RemoteScope", RemoteScope { node: Address::with_host_port("pekko", "system", "localhost", 2525) }),
    equal("Config", system_config()),
    equal("Empty Config", Config::default()),
    compared("FromConfig", FromConfig::default(), |config| {
      (config.router_dispatcher.clone(), config.resizer().is_some())
    }),
  ]
}

/// Lines 130-147.
fn routers() -> Vec<Scenario> {
  let pool = |kind| RouterConfig::new(kind, 25);
  let on_my_dispatcher = |kind| pool(kind).with_router_dispatcher("my-dispatcher");
  let within = Duration::from_secs(3);
  let full = on_my_dispatcher(PoolKind::Broadcast).with_pool_dispatcher(true).with_resizer(DefaultResizer::defaults());
  let nodes = vec![Address::with_host_port("pekko", "system", "localhost", 2525)];
  let remote = RemoteRouterConfig::new(pool(PoolKind::Random), nodes).expect("there is a node");
  vec![
    equal("DefaultResizer", DefaultResizer::defaults()),
    equal("BalancingPool", pool(PoolKind::Balancing)),
    equal("BalancingPool with custom dispatcher", on_my_dispatcher(PoolKind::Balancing)),
    equal("BroadcastPool", pool(PoolKind::Broadcast)),
    equal("BroadcastPool with custom dispatcher and resizer", full),
    equal("RandomPool", pool(PoolKind::Random)),
    equal("RandomPool with custom dispatcher", on_my_dispatcher(PoolKind::Random)),
    equal("RoundRobinPool", pool(PoolKind::RoundRobin)),
    equal("ScatterGatherFirstCompletedPool", pool(PoolKind::ScatterGatherFirstCompleted { within })),
    equal("TailChoppingPool", pool(PoolKind::TailChopping { within, interval: Duration::from_secs(1) })),
    equal("RemoteRouterConfig", RouterConfig::from(remote)),
  ]
}

/// Lines 148-151.
fn status_replies() -> Vec<Scenario> {
  vec![
    compared("StatusReply.success", StatusReply::success(Message::new(string("woho!"))), |reply| {
      text(success_of(reply))
    }),
    compared("StatusReply.Ack", StatusReply::success(Message::new(StatusReplyAck)), |reply| {
      success_of(reply).downcast_ref::<StatusReplyAck>().copied()
    }),
    compared("StatusReply.error(errorMessage)", StatusReply::<Message>::error_message("boho!"), |reply| {
      cause_of::<ErrorMessage>(reply.get_error())
    }),
    compared("StatusReply.error(exception)", StatusReply::<Message>::error(test_exception("boho!")), |reply| {
      content_of_exception(&cause_of::<BoundError>(reply.get_error()))
    }),
  ]
}
