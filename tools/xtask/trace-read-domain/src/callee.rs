// SPDX-License-Identifier: Apache-2.0
/// What an unqualified runner name refers to in the test file.
#[derive(Clone, Copy)]
pub enum Callee {
  /// Neither the test file's module nor an enclosing block defines or renames the name.
  Support,
  /// The file defines a function, const or static under the name, or renames an import to it.
  FileLocal,
}
