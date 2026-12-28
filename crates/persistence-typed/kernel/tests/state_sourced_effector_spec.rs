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

//! State-sourced aggregates over the real recovery permitter, on the thread of the test.
#[expect(dead_code, reason = "The standalone suite uses a subset of the shared effector test harness")]
mod effector {
  mod aggregate_fixture;
  mod threadless_boundary;

  pub(crate) use aggregate_fixture::{lost_messages, run_until_idle, test_kit_with_setup, TestKit};
  pub(crate) use threadless_boundary::ThreadlessBoundary;
}

use effector as threadless_boundary;

mod state_sourced_effector {
  mod account;
  #[expect(dead_code, reason = "The replay suite uses the rest of the held store")]
  mod held_store;
  mod lifecycle_spec;
  mod manifest_spec;
  mod pekko_spec;
  mod persistence_spec;
  mod resume_spec;
}
