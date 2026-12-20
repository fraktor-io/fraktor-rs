// SPDX-License-Identifier: Apache-2.0
/// Whether what a replay names is public API.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Surface {
  Public,
  Internal,
}
