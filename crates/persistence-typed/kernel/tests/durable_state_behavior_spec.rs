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

//! Effects of a durable state aggregate over a real actor system and store, on the thread of the test.
#[expect(dead_code, reason = "The standalone suite uses a subset of the shared effector test harness")]
mod effector {
  mod aggregate_fixture;
  mod threadless_boundary;

  pub(crate) use aggregate_fixture::{lost_messages, run_until_idle, test_kit_with_setup, TestKit};
  pub(crate) use threadless_boundary::ThreadlessBoundary;
}

use effector as threadless_boundary;

#[expect(dead_code, reason = "The effector suite uses the rest of the account and its store")]
mod state_sourced_effector {
  mod account;
  mod held_store;

  pub(crate) use account::{Fixture, Log, BACKOFF};
  pub(crate) use held_store::{settings_of, value_of, AsText, InStore, Request, Total};
}

mod durable_state_behavior {
  mod behavior_spec;
  mod bridge_spec;
  mod interceptor_spec;
  mod lifecycle_spec;
  mod null_empty_state_spec;
  mod primitive_state_spec;
  mod query_spec;
  mod reply_spec;
  mod revision_spec;
  mod runtime_store_spec;
  mod timers_spec;
}
