// SPDX-License-Identifier: Apache-2.0

//! Lazy HOCON substitution resolution with cycle detection and expansion budgets (#1013).

mod resolve_options;
mod resolved_slot;
mod resolver;
mod retained_layers;
mod retained_targets;
mod self_ref_window;
mod target_reads;

pub use resolve_options::ResolveOptions;
pub(crate) use resolved_slot::ResolvedSlot;
pub(crate) use resolver::resolve_object;
pub(crate) use retained_layers::RetainedLayers;
pub(crate) use retained_targets::RetainedTargets;
pub(crate) use self_ref_window::SelfRefWindow;
pub(crate) use target_reads::TargetReads;
