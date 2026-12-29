// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2020-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Ported from Pekko's `LocalActorRefProviderLogMessagesSpec` (v2.0.0,
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/LocalActorRefProviderLogMessagesSpec.scala`).

use std::any::Any;

use fraktor_actor_kernel::kernel::{
  actor::logging::LogLevel as KernelLogLevel, message::Message, serialization::SerializationExtension,
};
use fraktor_actor_typed_kernel::actor_ref::ActorRefResolver;
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit};

const DESER_LOGGER: &str = "org.apache.pekko.actor.LocalActorRefProvider.Deserialization";

fn debug_kit() -> ActorTestKit {
  let kit = ActorTestKit::new("LocalActorRefProviderLogMessagesSpec");
  kit.system().classic().event_stream().set_log_level(KernelLogLevel::Debug);
  kit
}

#[test]
fn local_actor_ref_provider_must_log_on_dedicated_serialization_logger_of_unknown_path() {
  let mut kit = debug_kit();
  let resolver = ActorRefResolver::get(kit.system());

  LoggingTestKit::debug("of unknown (invalid) path [dummy/path]").with_logger_name(DESER_LOGGER).expect(
    kit.system(),
    || {
      let resolved = resolver.resolve_actor_ref::<()>("dummy/path");
      assert_eq!(resolved.path(), kit.system().dead_letters::<()>().path());
    },
  );

  kit.shutdown_test_kit();
}

#[test]
fn local_actor_ref_provider_must_log_on_dedicated_serialization_logger_when_path_doesnt_match_existing_actor() {
  let mut kit = debug_kit();
  let invalid_path = kit.system().path().root().with_child("user").with_child("invalid");

  LoggingTestKit::debug("Resolve (deserialization) of path [user/invalid] doesn't match an active actor.")
    .with_logger_name(DESER_LOGGER)
    .expect(kit.system(), || {
      let resolved = kit.system().classic().resolve_actor_ref(&invalid_path);
      assert_eq!(resolved.path(), invalid_path);
    });

  kit.shutdown_test_kit();
}

#[test]
fn local_actor_ref_provider_must_log_on_dedicated_serialization_logger_when_of_foreign_path() {
  let mut kit = debug_kit();
  let mut other_kit = ActorTestKit::new("otherSystem");
  let foreign_path = other_kit.system().path().root().with_child("user").with_child("foo");

  LoggingTestKit::debug("Resolve (deserialization) of foreign path [fraktor://otherSystem/user/foo]")
    .with_logger_name(DESER_LOGGER)
    .expect(kit.system(), || {
      let resolved = kit.system().classic().resolve_actor_ref(&foreign_path);
      assert_eq!(resolved.path(), kit.system().classic().dead_letters().path());
    });

  other_kit.shutdown_test_kit();
  kit.shutdown_test_kit();
}

#[test]
fn local_actor_ref_provider_logs_unknown_path_when_serializer_initializes_resolver_first() {
  let mut kit = debug_kit();
  let serialization = kit.system().classic().extension(&SerializationExtension).expect("serialization extension");
  let message = Message::new(kit.system().dead_letters::<Box<dyn Any + Send>>());
  let serializer = serialization.find_serializer_for(&message).expect("serializer for ActorRef");
  let bytes = serializer.to_binary(&message).expect("serialize ActorRef via MiscMessageSerializer");
  assert!(!bytes.is_empty());

  let resolver = ActorRefResolver::get(kit.system());
  LoggingTestKit::debug("of unknown (invalid) path [dummy/path]").with_logger_name(DESER_LOGGER).expect(
    kit.system(),
    || {
      let resolved = resolver.resolve_actor_ref::<()>("dummy/path");
      assert_eq!(resolved.path(), kit.system().dead_letters::<()>().path());
    },
  );

  kit.shutdown_test_kit();
}

#[test]
fn local_actor_ref_provider_logs_unknown_path_for_foreign_serialized_string() {
  let mut kit = debug_kit();
  let resolver = ActorRefResolver::get(kit.system());

  LoggingTestKit::debug("of unknown (invalid) path [pekko://otherSystem/user/foo]")
    .with_logger_name(DESER_LOGGER)
    .expect(kit.system(), || {
      let resolved = resolver.resolve_actor_ref::<()>("pekko://otherSystem/user/foo");
      assert_eq!(resolved.path(), kit.system().dead_letters::<()>().path());
    });

  kit.shutdown_test_kit();
}
