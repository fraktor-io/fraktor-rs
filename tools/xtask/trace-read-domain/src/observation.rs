// SPDX-License-Identifier: Apache-2.0
/// Expression forms relevant to replay evidence.
#[derive(Clone, Copy)]
pub enum Observation {
  Helper,
  Binding,
  Include,
  Literal,
}
