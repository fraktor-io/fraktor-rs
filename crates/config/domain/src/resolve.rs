// SPDX-License-Identifier: Apache-2.0

//! Pure substitution-resolution cycle detection, lookup verdicts, and expansion budgets (#1012).

mod expansion_budget;
mod expansion_error;
mod resolve_verdict;
mod visit_error;
mod visit_stack;

pub use expansion_budget::ExpansionBudget;
pub use expansion_error::ExpansionError;
pub use resolve_verdict::ResolveVerdict;
pub use visit_error::VisitError;
pub use visit_stack::VisitStack;
