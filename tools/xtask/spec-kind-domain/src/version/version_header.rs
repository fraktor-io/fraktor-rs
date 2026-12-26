// SPDX-License-Identifier: Apache-2.0
use super::SpecVersion;

/// What a spec says about its version.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum VersionHeader {
  Omitted,
  Duplicate,
  Malformed,
  Declared(SpecVersion),
}
