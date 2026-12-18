// SPDX-License-Identifier: Apache-2.0
/// Origin of the path in a generator's spec field.
#[derive(Clone, Copy)]
pub enum SpecSource {
  Literal,
  ConstStr,
  Other,
}
