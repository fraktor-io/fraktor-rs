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

//! The drops of a handled command and of what it writes, against real persistent actors (#4039).

#[expect(dead_code, reason = "The standalone suite uses a subset of the shared effector test harness")]
mod effector {
  mod mbt_support_test;

  pub(crate) use mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant, ReplayDriver};
}

use effector as mbt_support_test;

mod handled_command_drop {
  mod child_process_test;
  mod replay;
  mod stage;
}
