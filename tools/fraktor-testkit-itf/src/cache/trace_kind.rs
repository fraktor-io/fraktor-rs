// SPDX-License-Identifier: Apache-2.0

use serde::{Deserialize, Serialize};

/// Generation mode recorded for a cached ITF trace manifest entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TraceKind {
  /// Simulation traces produced by `quint run --out-itf=...`.
  Run,
  /// Named test traces produced by `quint test --match=... --out-itf=...`.
  Test,
}
