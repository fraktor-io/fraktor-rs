// SPDX-License-Identifier: Apache-2.0

#[cfg(not(target_arch = "wasm32"))]
use quint_connect::Config;

/// Path configuration specifying where to locate state and nondet picks in an ITF state record.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReplayConfig {
  /// Path to the model state within each ITF state record (`&[]` means top level).
  pub state: &'static [&'static str],
  /// Path to a sum-type nondet record (`&[]` uses `mbt::actionTaken` and `mbt::nondetPicks`).
  pub nondet: &'static [&'static str],
}

#[cfg(not(target_arch = "wasm32"))]
impl From<Config> for ReplayConfig {
  fn from(config: Config) -> Self {
    Self { state: config.state, nondet: config.nondet }
  }
}

#[cfg(not(target_arch = "wasm32"))]
impl From<ReplayConfig> for Config {
  fn from(config: ReplayConfig) -> Self {
    Self { state: config.state, nondet: config.nondet }
  }
}
