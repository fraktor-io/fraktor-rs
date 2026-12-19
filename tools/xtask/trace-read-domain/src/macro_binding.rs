// SPDX-License-Identifier: Apache-2.0
/// How the test file binds a macro name invoked by the replay test.
#[derive(Clone, Copy, Eq, PartialEq, Ord, PartialOrd)]
pub enum MacroBinding {
  Builtin,
  Local,
  Unresolved,
}
