// SPDX-License-Identifier: Apache-2.0
//! Trace evidence available from a replay test and its reachable expressions.
#![no_std]

mod callee;
mod closure_site;
mod condition;
mod config_kind;
mod context;
mod macro_binding;
mod observation;
mod spec_source;
pub use callee::Callee;
pub use closure_site::ClosureSite;
pub use condition::Condition;
pub use config_kind::ConfigKind;
pub use context::Context;
pub use macro_binding::MacroBinding;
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
pub fn reads(ctx: Context, observed: Observation, matching: bool) -> bool {
  match (ctx, observed) {
    | (Context::Fixture, Observation::Include) | (Context::Quint, Observation::Runner | Observation::RunTest) => {
      matching
    },
    | _ => false,
  }
}

/// Check the generator of the configuration consumed by run_test.
pub fn configured_read(
  ctx: Context,
  runner: ConfigKind,
  generator: ConfigKind,
  source: SpecSource,
  same_path: bool,
) -> bool {
  match (runner, generator) {
    | (ConfigKind::Test, ConfigKind::Test) | (ConfigKind::Run, ConfigKind::Run) => match (ctx, source) {
      | (Context::Fixture, _) | (_, SpecSource::Other) => false,
      | _ => same_path,
    },
    | _ => false,
  }
}

/// An imported quint-connect runner config accepts either generator under any local name.
pub fn imported_read(ctx: Context, imported: bool, generator: ConfigKind, source: SpecSource, same_path: bool) -> bool {
  match (ctx, generator, source) {
    | (Context::Fixture, ..) | (_, ConfigKind::Other, _) | (.., SpecSource::Other) => false,
    | _ => imported && same_path,
  }
}

/// A caller can drop a propagated result, so the imported runner must be checked at the call.
pub fn imported_run(imported_config: bool, imported_runner: bool, checked: bool) -> bool {
  imported_config && imported_runner && checked
}

/// A Quint test generates the replay from its driver's attribute.
pub fn driver_read(ctx: Context, driver: bool, same_path: bool) -> bool {
  match ctx {
    | Context::Quint => driver && same_path,
    | _ => false,
  }
}

/// Only a negative control may run a copy derived from the registered spec.
pub fn mutant_read(ctx: Context, negative: bool, derived: bool) -> bool {
  match ctx {
    | Context::Fixture => false,
    | _ => negative && derived,
  }
}

/// `cfg(all(..))` folds its predicates from `Always`: one `Never` makes it `Never`.
pub fn cfg_all(acc: Condition, next: Condition) -> Condition {
  match (acc, next) {
    | (Condition::Never, _) | (_, Condition::Never) => Condition::Never,
    | (Condition::Always, Condition::Always) => Condition::Always,
    | _ => Condition::Unknown,
  }
}

/// `cfg(any(..))` folds its predicates from `Never`: one `Always` makes it `Always`.
pub fn cfg_any(acc: Condition, next: Condition) -> Condition {
  match (acc, next) {
    | (Condition::Always, _) | (_, Condition::Always) => Condition::Always,
    | (Condition::Never, Condition::Never) => Condition::Never,
    | _ => Condition::Unknown,
  }
}

/// `cfg(not(..))` swaps a known predicate and keeps an unknown one.
pub fn cfg_not(value: Condition) -> Condition {
  match value {
    | Condition::Always => Condition::Never,
    | Condition::Never => Condition::Always,
    | Condition::Unknown => Condition::Unknown,
  }
}

/// A statement runs when its `cfg` is not known false and no earlier statement of its block
/// diverged.
pub fn statement_runs(cfg: Condition, diverged: bool) -> bool {
  match cfg {
    | Condition::Never => false,
    | _ => !diverged,
  }
}

/// A diverging statement ends its block only when it is compiled unconditionally.
pub fn block_halts(cfg: Condition, diverging: bool) -> bool {
  match cfg {
    | Condition::Always => diverging,
    | _ => false,
  }
}

/// A branch runs unless its condition is known to select the other branch.
pub fn branch_runs(known: Condition, then_branch: bool) -> bool {
  match known {
    | Condition::Always => then_branch,
    | Condition::Never => !then_branch,
    | Condition::Unknown => true,
  }
}

/// A closure operand is taken as called. A `let`-bound closure runs only once its name is
/// mentioned again, and a closure statement is dropped without a call.
pub fn closure_runs(site: ClosureSite, mentioned: bool) -> bool {
  match site {
    | ClosureSite::Operand => true,
    | ClosureSite::Bound => mentioned,
    | ClosureSite::Statement => false,
  }
}

/// A runner name reads a trace when it names the support runner or a file-level wrapper that
/// forwards to one, never a stub, value or renamed import.
pub fn runner_call(resolved: Callee) -> bool {
  match resolved {
    | Callee::Support | Callee::Wrapper => true,
    | Callee::FileLocal => false,
  }
}

/// Built-in macro semantics apply only when the invocation resolves to the built-in macro.
pub fn builtin_macro(binding: MacroBinding) -> bool {
  match binding {
    | MacroBinding::Builtin => true,
    | MacroBinding::Local | MacroBinding::Unresolved => false,
  }
}

/// A helper parameter names the registered spec at a call only when every parameter and argument of
/// the call is compiled unconditionally, so their positions line up, the parameter cannot be
/// reassigned, and its argument names the registered spec.
pub fn parameter_spec(aligned: Condition, immutable: bool, argument: bool) -> bool {
  match aligned {
    | Condition::Always => immutable && argument,
    | Condition::Never | Condition::Unknown => false,
  }
}
