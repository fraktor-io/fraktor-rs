// SPDX-License-Identifier: Apache-2.0

//! Lazy HOCON substitution resolution with cycle detection, expansion budgets (#1013), and environment fallback (#1018).

mod active_layer;
mod env_fallback;
mod force_overrides;
mod remembered;
mod resolve_options;
mod resolved_slot;
pub(crate) mod resolver;

pub(crate) use force_overrides::force_overrides;
pub use resolve_options::ResolveOptions;
