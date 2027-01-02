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

//! Compare two live aggregates on independent held journal plugins.
#[expect(dead_code, reason = "The standalone suite uses a subset of the shared effector test harness")]
mod effector {
  mod aggregate_fixture;
  mod four_phase_host;
  mod mbt_support_test;
  mod threadless_boundary;

  pub(crate) use aggregate_fixture::{
    persistence_setup, run_until_idle, test_kit_with_setup, Answer, Event, HeldJournal, IdAdapter, TestKit,
  };
  pub(crate) use four_phase_host::{system_on_threads, Host, PATIENCE};
  pub(crate) use mbt_support_test::{assert_rejects_mutants, replay_cached, replay_mbt, Mutant, ReplayDriver};
  pub(crate) use threadless_boundary::ThreadlessBoundary;
}

use effector as aggregate_fixture;
use effector as mbt_support_test;
use effector as threadless_boundary;

mod event_sourced_behavior {
  mod backoff_commands_replay;
  mod drain;
  mod gated_replay_journal;
  mod journal_failure_replay;
  mod replay;
  mod sequence_number_replay;
}
