// SPDX-License-Identifier: Apache-2.0
/// Which upstream reference form the text before `@` takes, and whether each named part is well
/// formed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RefForm {
  /// `HOCON.md#<heading-anchor>`.
  Hocon {
    anchor: bool,
  },
  /// `README.md#<heading-anchor>`.
  Readme {
    anchor: bool,
  },
  /// `<Suite>.scala::<case>`.
  Suite {
    suite:     bool,
    case_name: bool,
  },
  /// `config/src/test/resources/<path>`.
  Resource {
    path: bool,
  },
  Unknown,
}
