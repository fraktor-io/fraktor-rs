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

use super::{SupervisionDirective, SupervisionFailureKind, SupervisionPolicy};

#[test]
fn default_policy_stops_death_pact_and_lifecycle_failures() {
  assert_eq!(SupervisionPolicy::Default.decide(SupervisionFailureKind::DeathPact), SupervisionDirective::Stop);
  assert_eq!(SupervisionPolicy::Default.decide(SupervisionFailureKind::Initialization), SupervisionDirective::Stop);
  assert_eq!(SupervisionPolicy::Default.decide(SupervisionFailureKind::Killed), SupervisionDirective::Stop);
  assert_eq!(SupervisionPolicy::Default.decide(SupervisionFailureKind::PostRestart), SupervisionDirective::Stop);
  assert_eq!(SupervisionPolicy::Default.decide(SupervisionFailureKind::MessageHandling), SupervisionDirective::Restart);
  assert_eq!(SupervisionPolicy::Default.decide(SupervisionFailureKind::NonException), SupervisionDirective::Escalate);
}

#[test]
fn stop_all_for_one_and_one_for_one_policies_match_pekko() {
  assert_eq!(SupervisionPolicy::StopAlways.decide(SupervisionFailureKind::DeathPact), SupervisionDirective::Stop);
  assert_eq!(
    SupervisionPolicy::StopAlways.decide(SupervisionFailureKind::NonException),
    SupervisionDirective::Escalate
  );

  assert_eq!(SupervisionPolicy::AllForOne.decide(SupervisionFailureKind::PostRestart), SupervisionDirective::Stop);
  assert_eq!(SupervisionPolicy::AllForOne.decide(SupervisionFailureKind::NonException), SupervisionDirective::Escalate);
  assert_eq!(SupervisionPolicy::AllForOne.decide(SupervisionFailureKind::DeathPact), SupervisionDirective::Restart);

  let o4o_stop_init = SupervisionPolicy::OneForOne { restart_initialization_failures: false };
  assert_eq!(o4o_stop_init.decide(SupervisionFailureKind::Initialization), SupervisionDirective::Stop);
  assert_eq!(o4o_stop_init.decide(SupervisionFailureKind::PostRestart), SupervisionDirective::Stop);
  assert_eq!(o4o_stop_init.decide(SupervisionFailureKind::MessageHandling), SupervisionDirective::Restart);

  let o4o_restart_init = SupervisionPolicy::OneForOne { restart_initialization_failures: true };
  assert_eq!(o4o_restart_init.decide(SupervisionFailureKind::Initialization), SupervisionDirective::Restart);
}
