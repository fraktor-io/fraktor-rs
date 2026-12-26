// SPDX-License-Identifier: Apache-2.0

//! Pure substitution-resolution cycle detection, lookup verdicts, stack windows, retention,
//! and expansion budgets (#1012, #1015).

mod expansion_budget;
mod expansion_error;
mod layer_retention;
mod layer_window;
mod open_window;
mod read_scope;
mod resolve_verdict;
mod stack_window;
mod target_retention;
mod visit_error;
mod visit_stack;
mod window_alias;
mod window_reads;
mod window_relevance;

pub use expansion_budget::ExpansionBudget;
pub use expansion_error::ExpansionError;
pub use layer_retention::LayerRetention;
pub use layer_window::LayerWindow;
pub use open_window::OpenWindow;
pub use read_scope::ReadScope;
pub use resolve_verdict::ResolveVerdict;
pub use stack_window::StackWindow;
pub use target_retention::TargetRetention;
pub use visit_error::VisitError;
pub use visit_stack::VisitStack;
pub use window_alias::WindowAlias;
pub use window_reads::WindowReads;
pub use window_relevance::WindowRelevance;
