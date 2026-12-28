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

//! Pure input summary for choosing which supervision strategy decides a failure.

use super::SupervisionFailureKind;

/// The pure flags `Executor::choose_decision` inspects to pick which
/// `SupervisorStrategy` decides a child's failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StrategySelectionInput {
  /// The kind of failure being decided.
  pub failure_kind: SupervisionFailureKind,
  /// Whether the deciding parent is below the top-level `/user` guardian.
  pub parent_not_top: bool,
  /// Whether the failure arrived by escalation from a descendant.
  pub escalation: bool,
  /// Whether the parent has a governing strategy installed.
  pub has_governing: bool,
  /// Whether the governing strategy is an all-for-one strategy.
  pub governing_is_all_for_one: bool,
  /// Whether the governing strategy carries a caller-installed custom decider.
  pub governing_has_custom_decider: bool,
  /// Whether the child entry carries a spawn-attached strategy.
  pub has_spawn: bool,
  /// Whether the spawn-attached strategy is an all-for-one strategy.
  pub spawn_is_all_for_one: bool,
  /// Whether the spawn-attached strategy carries a caller-installed custom decider.
  pub spawn_has_custom_decider: bool,
}
