// SPDX-License-Identifier: Apache-2.0
//! Trace evidence available from a replay test and its reachable expressions.
#![no_std]

mod call;
mod config_kind;
mod context;
mod observation;
mod spec_source;
pub use call::Call;
pub use config_kind::ConfigKind;
pub use context::Context;
pub use observation::Observation;
pub use spec_source::SpecSource;

/// A helper starts its own body. A binding inherits its reference's context.
pub fn follow(context: Context, observation: Observation, unique: bool) -> Option<Context> {
  if !unique {
    return None;
  }
  match (context, observation) {
    | (Context::Fixture, Observation::Helper | Observation::Binding) => Some(Context::Fixture),
    | (Context::Quint | Context::Argument, Observation::Helper) => Some(Context::Quint),
    | (Context::Argument, Observation::Binding) => Some(Context::Argument),
    | _ => None,
  }
}

/// An include reads a fixture. A spec string counts only inside a runner argument.
pub fn reads(context: Context, observation: Observation, same_path: bool) -> bool {
  match (context, observation) {
    | (Context::Fixture, Observation::Include) | (Context::Argument, Observation::Literal) => same_path,
    | _ => false,
  }
}

/// The run name and seed of a named config are never specification paths.
pub fn argument(context: Context, call: Call, first: bool) -> Context {
  match (context, call) {
    | (Context::Fixture, _) => Context::Fixture,
    | (_, Call::NamedConfig) if !first => Context::Quint,
    | (_, Call::Runner | Call::NamedConfig) => Context::Argument,
    | (_, Call::Other) => context,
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
