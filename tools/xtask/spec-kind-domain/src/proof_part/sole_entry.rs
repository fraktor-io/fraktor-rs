// SPDX-License-Identifier: Apache-2.0
use super::{NamedParent, Steps};

/// What the one entry of a part says.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SoleEntry {
  pub parent:         NamedParent,
  pub max_steps:      Steps,
  pub full_max_steps: Steps,
}
