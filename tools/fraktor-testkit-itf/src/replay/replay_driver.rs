// SPDX-License-Identifier: Apache-2.0

use std::fmt::Debug;

use anyhow::Result;
use serde::de::DeserializeOwned;

use super::{ReplayConfig, StepView};

/// Driver abstraction shared across cached ITF replay and live `quint-connect` execution.
pub trait ReplayDriver: Sized {
  /// Observable state compared after each replayed step.
  type State: PartialEq + DeserializeOwned + Debug;

  /// Applies one trace step to the implementation under test.
  ///
  /// # Errors
  ///
  /// Returns an error if the action is unknown or the implementation encounters a failure.
  fn step(&mut self, step: &dyn StepView) -> Result<()>;

  /// Captures the implementation's current observable state for comparison against the spec.
  ///
  /// # Errors
  ///
  /// Returns an error if the state cannot be extracted from the implementation.
  fn observe_state(&self) -> Result<Self::State>;

  /// Specifies where to locate state and nondet picks in each ITF state record.
  #[must_use]
  fn config() -> ReplayConfig {
    ReplayConfig::default()
  }
}
