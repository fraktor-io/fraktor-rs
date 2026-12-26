// SPDX-License-Identifier: Apache-2.0

//! Lazy HOCON substitution resolution with cycle detection and expansion budgets (#1013).

mod active_evaluations;
mod concatenation;
mod evaluation_key;
mod halt;
mod layer;
mod layer_stack;
mod lazy_object;
mod lookup_mode;
mod memo_tables;
mod node;
mod resolve_options;
mod resolved_slot;
mod resolver;
mod retained;
mod scope_table;

pub use resolve_options::ResolveOptions;
pub(crate) use resolver::resolve_object;
