// SPDX-License-Identifier: Apache-2.0
/// Where a scenario ID appears: in `scenarios.feature`, under `scenarios` in `links.yaml`, or both.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Presence {
  Feature,
  Links,
  Both,
}
