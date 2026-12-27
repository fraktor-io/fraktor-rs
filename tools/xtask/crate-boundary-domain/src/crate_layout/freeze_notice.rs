// SPDX-License-Identifier: Apache-2.0
/// What every run says about the table of frozen domain crates.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FreezeNotice {
  /// Warn about each frozen crate.
  EachCrate,
  /// No row is left: ask for the deletion of the table.
  EmptyTable,
}
