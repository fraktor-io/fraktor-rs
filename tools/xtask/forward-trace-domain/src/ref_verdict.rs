// SPDX-License-Identifier: Apache-2.0
/// The decision on one upstream source reference.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RefVerdict {
  WellFormed,
  /// Neither `HOCON.md#<anchor>` nor `<Suite>.scala::<case>`, as in `ConfigTest.scala:63@v1.4.9`.
  UnknownForm,
  /// The reference does not end in `@v1.4.9`.
  Unpinned,
  BadAnchor,
  BadSuite,
  BadCase,
}
