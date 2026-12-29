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

//! Ported from Pekko's `LogMessagesSpec` (v2.0.0,
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/LogMessagesSpec.scala`).

use std::collections::BTreeMap;

use fraktor_actor_kernel::kernel::actor::logging::LogLevel as KernelLogLevel;
use fraktor_actor_typed_kernel::{
  behavior::{Behavior, Behaviors},
  logging::{LogLevel, LogOptions},
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit};

fn debug_kit() -> ActorTestKit {
  let kit = ActorTestKit::new("LogMessagesSpec");
  kit.system().classic().event_stream().set_log_level(KernelLogLevel::Debug);
  kit
}

fn mdc(entries: &[(&str, &str)]) -> BTreeMap<String, String> {
  entries.iter().map(|(key, value)| ((*key).to_owned(), (*value).to_owned())).collect()
}

#[test]
fn the_log_messages_behavior_should_log_messages_and_signals() {
  let mut kit = debug_kit();
  let behavior: Behavior<String> = Behaviors::log_messages(Behaviors::ignore());
  let actor = kit.spawn(behavior);

  LoggingTestKit::debug(format!("actor [{}] received message: Hello", actor.path())).expect(kit.system(), || {
    actor.tell(String::from("Hello"));
  });

  LoggingTestKit::debug(format!("actor [{}] received signal: PostStop", actor.path())).expect(kit.system(), || {
    kit.stop(&actor);
  });

  kit.shutdown_test_kit();
}

#[test]
fn the_log_messages_behavior_should_log_messages_with_provided_log_level() {
  let mut kit = debug_kit();
  let opts = LogOptions::new().with_level(LogLevel::Info);
  let behavior: Behavior<String> = Behaviors::log_messages_with_options(opts, Behaviors::ignore());
  let actor = kit.spawn(behavior);

  LoggingTestKit::info(format!("actor [{}] received message: Hello", actor.path())).expect(kit.system(), || {
    actor.tell(String::from("Hello"));
  });

  LoggingTestKit::info(format!("actor [{}] received signal: PostStop", actor.path())).expect(kit.system(), || {
    kit.stop(&actor);
  });

  kit.shutdown_test_kit();
}

#[test]
fn the_log_messages_behavior_should_log_messages_with_provided_logger() {
  let mut kit = debug_kit();
  let logger = kit.system().log();
  let opts = LogOptions::new().with_logger(logger);
  let behavior: Behavior<String> = Behaviors::log_messages_with_options(opts, Behaviors::ignore());
  let actor = kit.spawn(behavior);

  LoggingTestKit::debug(format!("actor [{}] received message: Hello", actor.path())).expect(kit.system(), || {
    actor.tell(String::from("Hello"));
  });

  LoggingTestKit::debug(format!("actor [{}] received signal: PostStop", actor.path())).expect(kit.system(), || {
    kit.stop(&actor);
  });

  kit.shutdown_test_kit();
}

#[test]
fn the_log_messages_behavior_should_not_log_messages_when_not_enabled() {
  let mut kit = debug_kit();
  let opts = LogOptions::new().with_enabled(false);
  let behavior: Behavior<String> = Behaviors::log_messages_with_options(opts, Behaviors::ignore());
  let actor = kit.spawn(behavior);

  LoggingTestKit::debug(format!("actor [{}] received message: Hello", actor.path())).with_occurrences(0).expect(
    kit.system(),
    || {
      actor.tell(String::from("Hello"));
    },
  );

  LoggingTestKit::debug(format!("actor [{}] received signal: PostStop", actor.path())).with_occurrences(0).expect(
    kit.system(),
    || {
      kit.stop(&actor);
    },
  );

  kit.shutdown_test_kit();
}

#[test]
fn the_log_messages_behavior_should_log_messages_with_decorated_mdc_values() {
  let mut kit = debug_kit();
  let opts = LogOptions::new().with_level(LogLevel::Debug);
  let entries = mdc(&[("mdc", "true")]);
  let behavior = Behaviors::with_mdc(
    entries.clone(),
    |_: &String| BTreeMap::new(),
    Behaviors::log_messages_with_options(opts, Behaviors::ignore()),
  );
  let actor = kit.spawn(behavior);

  LoggingTestKit::debug(format!("actor [{}] received message: Hello", actor.path())).with_mdc(entries.clone()).expect(
    kit.system(),
    || {
      actor.tell(String::from("Hello"));
    },
  );

  LoggingTestKit::debug(format!("actor [{}] received signal: PostStop", actor.path())).with_mdc(entries).expect(
    kit.system(),
    || {
      kit.stop(&actor);
    },
  );

  kit.shutdown_test_kit();
}

#[test]
fn the_log_messages_behavior_should_log_messages_with_different_decorated_mdc_values_in_different_actors() {
  let mut kit = debug_kit();
  let opts = LogOptions::new().with_level(LogLevel::Debug);
  let mdc1 = mdc(&[("mdc", "true")]);
  let behavior1 = Behaviors::with_mdc(
    mdc1.clone(),
    |_: &String| BTreeMap::new(),
    Behaviors::log_messages_with_options(opts.clone(), Behaviors::ignore()),
  );
  let mdc2 = mdc(&[("mdc", "false")]);
  let behavior2 = Behaviors::with_mdc(
    mdc2.clone(),
    |_: &String| BTreeMap::new(),
    Behaviors::log_messages_with_options(opts, Behaviors::ignore()),
  );

  let ref2 = kit.spawn(behavior2);
  LoggingTestKit::debug(format!("actor [{}] received message: Hello", ref2.path())).with_mdc(mdc2.clone()).expect(
    kit.system(),
    || {
      ref2.tell(String::from("Hello"));
    },
  );

  let ref1 = kit.spawn(behavior1);
  LoggingTestKit::debug(format!("actor [{}] received message: Hello", ref1.path())).with_mdc(mdc1.clone()).expect(
    kit.system(),
    || {
      ref1.tell(String::from("Hello"));
    },
  );

  LoggingTestKit::debug(format!("actor [{}] received signal: PostStop", ref2.path())).with_mdc(mdc2).expect(
    kit.system(),
    || {
      kit.stop(&ref2);
    },
  );

  LoggingTestKit::debug(format!("actor [{}] received signal: PostStop", ref1.path())).with_mdc(mdc1).expect(
    kit.system(),
    || {
      kit.stop(&ref1);
    },
  );

  kit.shutdown_test_kit();
}

#[test]
fn the_log_messages_behavior_should_log_messages_of_different_type() {
  let mut kit = debug_kit();
  let behavior: Behavior<String> = Behaviors::log_messages(Behaviors::ignore::<String>());
  let actor = kit.spawn(behavior);

  LoggingTestKit::debug(format!("actor [{}] received message: 13", actor.path())).expect(kit.system(), || {
    actor.unsafe_upcast::<i32>().tell(13);
  });

  kit.shutdown_test_kit();
}
