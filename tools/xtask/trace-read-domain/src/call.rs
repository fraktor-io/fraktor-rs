// SPDX-License-Identifier: Apache-2.0
/// Which arguments of a call can name a Quint specification.
#[derive(Clone, Copy)]
pub enum Call {
  Other,
  Runner,
  NamedConfig,
}
