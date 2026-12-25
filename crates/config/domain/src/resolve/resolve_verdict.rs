// SPDX-License-Identifier: Apache-2.0

//! Lookup resolution verdicts for required and optional HOCON substitutions (#1012).

/// Decision for a single substitution lookup across the configuration tree and environment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResolveVerdict {
  /// A value (including `null`) exists in the configuration tree and blocks environment fallback.
  UseTreeValue,
  /// No value exists in the tree, environment fallback is enabled, and an env variable is set.
  UseEnvFallback,
  /// An optional substitution (`${?path}`) has no value and is omitted without error.
  OmitOptional,
  /// A required substitution (`${path}`) has no value and fails resolution.
  ErrorUnresolved,
}

impl ResolveVerdict {
  /// Decides the lookup outcome per `HOCON.md` "Substitutions" and
  /// "Substitution fallback to environment variables".
  pub fn decide(optional: bool, tree_present: bool, use_env_fallback: bool, env_present: bool) -> Self {
    if tree_present {
      return Self::UseTreeValue;
    }
    if use_env_fallback && env_present {
      return Self::UseEnvFallback;
    }
    if optional {
      Self::OmitOptional
    } else {
      Self::ErrorUnresolved
    }
  }

  /// Decides the outcome of a substitution whose target ran into a cycle. An optional substitution on
  /// the cycle treats it as a missing value (`HOCON.md` "Self-Referential Substitutions"). A cycle
  /// that the substitution only leads to stays an error.
  pub fn decide_cycle(optional: bool, on_cycle: bool) -> Self {
    if optional && on_cycle {
      Self::OmitOptional
    } else {
      Self::ErrorUnresolved
    }
  }

  /// Returns `true` when this verdict represents a resolution error.
  pub fn is_error(self) -> bool {
    matches!(self, Self::ErrorUnresolved)
  }

  /// Returns `true` when this verdict supplies a value from the tree or environment.
  pub fn yields_value(self) -> bool {
    matches!(self, Self::UseTreeValue | Self::UseEnvFallback)
  }
}
