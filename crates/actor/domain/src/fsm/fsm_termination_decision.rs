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

//! Pure decision for `FSM.terminate`.

/// Decision produced by the pure guard of `FSM.terminate`.
///
/// Mirrors `org.apache.pekko.actor.FSM.terminate` (Pekko v2.0.0 `FSM.scala`
/// lines 924-946): termination runs only while no stop reason is recorded,
/// installs the stopping state and data before invoking the termination
/// handler, and does nothing on a second call until a transition clears the
/// recorded reason.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct FsmTerminationDecision {
  /// Whether termination proceeds (`false` when a stop reason is already recorded).
  pub proceed: bool,
  /// Whether the stopping state and data are installed and handed to the handler.
  pub invoke_handler: bool,
  /// Whether the stopping state name comes from `target` rather than `current`.
  pub use_target_state: bool,
  /// Whether the stopping data comes from `data` rather than `current`.
  pub use_new_data: bool,
}

impl FsmTerminationDecision {
  /// Decides whether `terminate` proceeds and which state and data it installs.
  pub fn decide(stop_reason_recorded: bool, has_current: bool, has_target: bool, has_data: bool) -> Self {
    if stop_reason_recorded {
      return Self { proceed: false, invoke_handler: false, use_target_state: false, use_new_data: false };
    }
    let has_next_name = has_target || has_current;
    let has_next_data = has_data || has_current;
    let invoke_handler = has_next_name && has_next_data;
    Self { proceed: true, invoke_handler, use_target_state: has_target, use_new_data: has_data }
  }
}
