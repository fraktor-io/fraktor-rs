// SPDX-License-Identifier: Apache-2.0

//! Pure substitution-resolution cycle detection, lookup verdicts, stack windows, and expansion budgets (#1012, #1015).

mod expansion_budget;
mod expansion_error;
mod layer_window;
mod resolve_verdict;
mod stack_window;
mod visit_error;
mod visit_stack;

pub use expansion_budget::ExpansionBudget;
pub use expansion_error::ExpansionError;
pub use layer_window::LayerWindow;
pub use resolve_verdict::ResolveVerdict;
pub use stack_window::StackWindow;
pub use visit_error::VisitError;
pub use visit_stack::VisitStack;
