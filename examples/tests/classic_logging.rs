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

//! Checks the DEBUG, INFO and WARNING logs of the classic logging example's actor.

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_examples::classic_logging::logging_actor_props;
use fraktor_testkit::{event_filter::EventFilter, fraktorspec::FraktorSpec};

fn debug_spec(name: &str) -> FraktorSpec {
  let setup = ActorSystemSetup::empty()
    .and(LoggingSettings::defaults().with_stdout_log_level(LogLevel::Off).with_log_level(LogLevel::Debug));
  FraktorSpec::with_setup(name, setup)
}

#[test]
fn logs_starting_at_debug_when_created() {
  let mut spec = debug_spec("classic-logging-start-test");
  let filter = EventFilter::debug().with_message("Starting").with_occurrences(1);
  spec.intercept(&filter, |spec| spec.system_mut().actor_of(logging_actor_props()));
  spec.terminate();
}

#[test]
fn logs_test_at_info_and_other_text_at_warning() {
  let mut spec = debug_spec("classic-logging-receive-test");
  let actor = spec.system_mut().actor_of(logging_actor_props());
  let sender = spec.test_actor();

  let info = EventFilter::info().with_message("Received test").with_occurrences(1);
  spec.intercept(&info, |_| actor.tell("test", sender.clone()));
  for text in ["hello", "goodbye"] {
    let warning = EventFilter::warning().with_message(&format!("Received unknown message: {text}")).with_occurrences(1);
    spec.intercept(&warning, |_| actor.tell(text, sender.clone()));
  }
  spec.terminate();
}
