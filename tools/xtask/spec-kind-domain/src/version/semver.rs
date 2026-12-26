// SPDX-License-Identifier: Apache-2.0
/// The version of the rules that a spec is written to.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SpecVersion {
  pub major: u32,
  pub minor: u32,
  pub patch: u32,
}
