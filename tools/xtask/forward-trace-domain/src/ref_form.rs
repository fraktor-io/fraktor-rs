// SPDX-License-Identifier: Apache-2.0
/// Which of the two upstream reference forms the text before `@` takes, and whether each named
/// part is well formed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RefForm {
  /// `HOCON.md#<heading-anchor>`.
  Hocon {
    anchor: bool,
  },
  /// `<Suite>.scala::<case>`.
  Suite {
    suite:     bool,
    case_name: bool,
  },
  Unknown,
}
