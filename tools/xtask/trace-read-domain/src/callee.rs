// SPDX-License-Identifier: Apache-2.0
/// What an unqualified runner name refers to in the test file.
#[derive(Clone, Copy)]
pub enum Callee {
  /// Neither the test file's module nor an enclosing block defines or renames the name.
  Support,
  /// A file-level function under the name whose body calls a runner other than itself.
  Wrapper,
  /// Any other function, const or static under the name, or an import renamed to it.
  FileLocal,
}
