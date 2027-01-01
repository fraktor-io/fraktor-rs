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

//! Durable state aggregates against the contracts of their effects and of their full stash.
#[expect(dead_code, reason = "The standalone suite uses a subset of the shared effector test harness")]
mod effector {
  mod aggregate_fixture;
  mod four_phase_host;
  mod mbt_support_test;
  mod threadless_boundary;

  pub(crate) use aggregate_fixture::{
    persistence_setup, run_until_idle, test_kit_with_setup, Answer, HeldJournal, TestKit,
  };
  pub(crate) use four_phase_host::{Host, PATIENCE};
  pub(crate) use mbt_support_test::{assert_rejects_mutants, pick, replay_cached, replay_mbt, Mutant, ReplayDriver};
  pub(crate) use threadless_boundary::ThreadlessBoundary;
}

use effector as aggregate_fixture;
use effector as mbt_support_test;
use effector as threadless_boundary;

#[expect(dead_code, reason = "The effector suite uses the rest of the held store")]
mod state_sourced_effector {
  mod held_store;

  pub(crate) use held_store::{now, value_of, AsText, HeldStore, InStore, Request, Total};
}

mod durable_state_behavior {
  mod overflow_replay;
  mod replay;
  mod test_kit_replay;
}

mod closure_drop {
  mod child_process_test;
  mod replay;
  mod stage;
}

mod owner_drop {
  mod replay;
  mod stage;
}

mod test_kit_panic_drop {
  mod replay;
  mod stage;
}
