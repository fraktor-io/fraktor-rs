// SPDX-License-Identifier: Apache-2.0
use serde::{Deserialize, Serialize};
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Binary {
  pub(super) package: String,
  pub(super) manifest: String,
  pub(super) target: String,
  pub(super) kinds: [String; 1],
  pub(super) listed: bool,
  pub(super) mode: String,
  pub(super) compiled: Vec<String>,
  pub(super) ignored: Vec<String>,
  pub(super) selected: Vec<String>,
}
