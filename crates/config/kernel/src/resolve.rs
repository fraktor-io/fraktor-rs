// SPDX-License-Identifier: Apache-2.0

//! Lazy HOCON substitution resolution with cycle detection and expansion budgets (#1013).

mod resolve_options;
mod resolved_slot;
mod resolver;

pub use resolve_options::ResolveOptions;
pub(crate) use resolver::resolve_object;
