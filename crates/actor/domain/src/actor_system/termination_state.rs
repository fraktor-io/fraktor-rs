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

//! Pure decision of what the end of an actor system comes to.

use super::PayloadVerdict;

#[cfg(test)]
#[path = "termination_state_test.rs"]
mod tests;

/// What the end of an actor system has come to, without the values that it carries.
///
/// The reports of the end form a chain of `andThen`. Each hands on the failure of the one
/// before it unless its own report fails (`ActorSystem.scala:1335-1363`), and the future that
/// they complete keeps its first outcome. The kernel holds the failure, the end and the lock,
/// and asks here which value it keeps. It follows `outcomeAfter` and `driven` in
/// `crates/actor/kernel/specs/interface/termination_callback_end_contract.qnt`.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub enum TerminationState {
  /// The system has not ended, and no report has failed.
  Pending,
  /// The system has not ended, and a report has failed.
  Failing,
  /// The system has ended without a failed report.
  Completed,
  /// The system has ended with the failure of its last failed report.
  Failed,
}

impl TerminationState {
  /// Takes the failure of a report, and returns the next state with what to do with the failure.
  ///
  /// The failure takes the place of an earlier one (`ActorSystem.scala:1351`,
  /// `AbstractDispatcher.scala:220-224`). After the end it changes nothing.
  #[must_use]
  pub const fn report_failed(self) -> (Self, PayloadVerdict) {
    match self {
      | Self::Pending | Self::Failing => (Self::Failing, PayloadVerdict::Keep),
      | Self::Completed | Self::Failed => (self, PayloadVerdict::HandBack),
    }
  }

  /// Takes the end of the system, and returns the next state with what to do with the end.
  ///
  /// A failed report decides over the end (`ActorSystem.scala:1335-1363`). A second end changes
  /// nothing.
  #[must_use]
  pub const fn complete(self) -> (Self, PayloadVerdict) {
    match self {
      | Self::Pending => (Self::Completed, PayloadVerdict::Keep),
      | Self::Failing => (Self::Failed, PayloadVerdict::HandBack),
      | Self::Completed | Self::Failed => (self, PayloadVerdict::HandBack),
    }
  }

  /// Returns whether the system has ended.
  #[must_use]
  pub const fn has_ended(self) -> bool {
    matches!(self, Self::Completed | Self::Failed)
  }
}
