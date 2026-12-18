// SPDX-License-Identifier: Apache-2.0
//! Trace evidence available from a replay test and its reachable expressions.
#![no_std]

mod config_kind;
mod context;
mod observation;
mod spec_source;
pub use config_kind::ConfigKind;
pub use context::Context;
pub use observation::Observation;
pub use spec_source::SpecSource;

/// A binding in a narrower scope replaces the previous match, even when unknown.
pub fn resolve(outer: bool, binding: Option<bool>) -> bool {
  match binding {
    | Some(inner) => inner,
    | None => outer,
  }
}

/// Constructing a config is not a replay. Only its use by run_test consumes it.
pub fn reads(context: Context, observation: Observation, matching: bool) -> bool {
  match (context, observation) {
    | (Context::Fixture, Observation::Include) | (Context::Quint, Observation::Runner | Observation::RunTest) => {
      matching
    },
    | _ => false,
  }
}

/// Check the generator of the configuration consumed by run_test.
pub fn configured_read(
  context: Context,
  runner: ConfigKind,
  generator: ConfigKind,
  source: SpecSource,
  same_path: bool,
) -> bool {
  match (runner, generator) {
    | (ConfigKind::Test, ConfigKind::Test) | (ConfigKind::Run, ConfigKind::Run) => match (context, source) {
      | (Context::Fixture, _) | (_, SpecSource::Other) => false,
      | _ => same_path,
    },
    | _ => false,
  }
}

/// A Quint test generates the replay from its driver's attribute.
pub fn driver_read(context: Context, driver: bool, same_path: bool) -> bool {
  match context {
    | Context::Quint => driver && same_path,
    | _ => false,
  }
}

/// Only a negative control may run a copy derived from the registered spec.
pub fn mutant_read(context: Context, negative: bool, derived: bool) -> bool {
  match context {
    | Context::Fixture => false,
    | _ => negative && derived,
  }
}
