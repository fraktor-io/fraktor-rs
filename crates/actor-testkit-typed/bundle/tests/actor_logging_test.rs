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

//! Ported from Apache Pekko v2.0.0,
//! `actor-typed-tests/src/test/java/org/apache/pekko/actor/typed/javadsl/ActorLoggingTest.java`.
//!
//! Upstream drops the result of `eventFilter.awaitDone` (`ActorLoggingTest.java:82,
//! 114, 132`), which returns `false` on a timeout instead of throwing
//! (`TestEventListener.scala:107-110`), so its cases pass whatever is logged.
//! The port checks the events that Pekko v2.0.0 logs:
//!
//! - `logging_provides_mdc` sends the message that the original only declares.
//! - `log_messages_behavior` expects the text of `LogMessagesInterceptor`
//!   (`InterceptorImpl.scala:159`), which is logged at debug level.
//!
//! `loggingProvidesClassWhereLogWasCalled` compares the class that the JVM
//! reads from the stack trace, which Rust has no equivalent for. The last test
//! checks the logger's own name in its place.

use std::{any::type_name, collections::BTreeMap};

use fraktor_actor_kernel::kernel::actor::logging::LogLevel as KernelLogLevel;
use fraktor_actor_typed_kernel::behavior::Behaviors;
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit};

/// Stands for the test class that the original compares with.
struct ActorLoggingTest;

/// `Message` of the `Protocol` (`ActorLoggingTest.java:47-61`).
#[derive(Debug)]
struct Message {
  transaction_id: String,
}

// `loggingProvidesMDC` (`ActorLoggingTest.java:85-115`)
#[test]
fn logging_provides_mdc() {
  let mut kit = ActorTestKit::new("ActorLoggingTest");
  let behavior = Behaviors::with_mdc(
    BTreeMap::new(),
    |message: &Message| BTreeMap::from([(String::from("txId"), message.transaction_id.clone())]),
    Behaviors::receive(|context, message: Message| {
      context.log().info(&format!("{message:?}"));
      Behaviors::same()
    }),
  );

  let actor = kit.spawn(behavior);
  LoggingTestKit::info("Message")
    .with_mdc(BTreeMap::from([(String::from("txId"), String::from("tx-1"))]))
    .expect(kit.system(), || actor.tell(Message { transaction_id: String::from("tx-1") }));

  kit.shutdown_test_kit();
}

// `logMessagesBehavior` (`ActorLoggingTest.java:117-133`)
#[test]
fn log_messages_behavior() {
  let mut kit = ActorTestKit::new("ActorLoggingTest");
  kit.system().classic().event_stream().set_log_level(KernelLogLevel::Debug);

  let actor = kit.spawn(Behaviors::log_messages(Behaviors::empty::<String>()));
  LoggingTestKit::debug(format!("actor [{}] received message: Hello", actor.path()))
    .expect(kit.system(), || actor.tell(String::from("Hello")));

  kit.shutdown_test_kit();
}

// In place of `loggingProvidesClassWhereLogWasCalled` (`ActorLoggingTest.java:63-83`)
#[test]
fn alternative_logger_name_identifies_where_the_log_was_called() {
  let mut kit = ActorTestKit::new("ActorLoggingTest");
  let logger_name = type_name::<ActorLoggingTest>();
  let behavior = Behaviors::setup::<String, _>(move |context| {
    context.set_logger_name(logger_name);
    context.log().info("Starting up");
    Behaviors::empty()
  });

  LoggingTestKit::info("Starting up")
    .with_custom(move |event| event.logger_name() == logger_name)
    .expect(kit.system(), || kit.spawn(behavior));

  kit.shutdown_test_kit();
}
