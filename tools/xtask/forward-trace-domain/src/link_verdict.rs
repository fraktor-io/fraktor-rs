// SPDX-License-Identifier: Apache-2.0
/// The decision on the links of one scenario ID.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LinkVerdict {
  Linked,
  /// The scenario has no entry under `scenarios` in `links.yaml`.
  Unlinked,
  /// `links.yaml` links a scenario that `scenarios.feature` does not have.
  Orphan,
  /// The entry has neither `quint_runs` nor `quint_excluded_reason`.
  NoQuint,
}
