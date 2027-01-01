// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use super::SupervisorDecision::{FailStopped, PrepareRestart, Propagate, SignalPreRestartAndPrepare};

#[test]
fn a_refused_restart_propagates_the_failure() {
  for restart in [PrepareRestart, SignalPreRestartAndPrepare] {
    assert_eq!(restart.apply_restart_admission(false), Propagate);
  }
}

#[test]
fn an_admitted_restart_goes_on_as_decided() {
  for restart in [PrepareRestart, SignalPreRestartAndPrepare] {
    assert_eq!(restart.apply_restart_admission(true), restart);
  }
}

#[test]
fn a_decision_that_restarts_nothing_ignores_the_admission() {
  for decision in [Propagate, FailStopped] {
    for admitted in [false, true] {
      assert_eq!(decision.apply_restart_admission(admitted), decision);
    }
  }
}
