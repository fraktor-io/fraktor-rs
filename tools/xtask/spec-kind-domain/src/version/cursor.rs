// SPDX-License-Identifier: Apache-2.0
/// How much of a version is read: the complete components, and the one being read, which is `None`
/// before its first digit.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Cursor {
  Major(Option<u32>),
  Minor(u32, Option<u32>),
  Patch(u32, u32, Option<u32>),
}
