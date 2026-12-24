// SPDX-License-Identifier: Apache-2.0

use itf::Value;
#[cfg(not(target_arch = "wasm32"))]
use quint_connect::Step;

/// Read-only view of one Quint trace step, shared by live `quint-connect` and cached ITF replay.
pub trait StepView {
  /// Returns the name of the Quint action taken at this step.
  fn action_taken(&self) -> &str;

  /// Returns the nondeterministic pick recorded under `name`, if present.
  fn nondet_pick(&self, name: &str) -> Option<&Value>;
}

#[cfg(not(target_arch = "wasm32"))]
impl StepView for Step {
  fn action_taken(&self) -> &str {
    self.action_taken.as_str()
  }

  fn nondet_pick(&self, name: &str) -> Option<&Value> {
    self.nondet_picks.get(name)
  }
}
