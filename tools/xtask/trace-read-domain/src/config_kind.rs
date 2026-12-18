// SPDX-License-Identifier: Apache-2.0
/// The runner and generator must describe the same kind of Quint execution.
#[derive(Clone, Copy)]
pub enum ConfigKind {
  Test,
  Run,
  Other,
}
