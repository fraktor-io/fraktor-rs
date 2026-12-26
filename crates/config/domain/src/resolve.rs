// SPDX-License-Identifier: Apache-2.0

//! Pure substitution-resolution cycle detection, lookup verdicts, self-reference scopes, and
//! expansion budgets (#1012, #1015).

mod cycle_verdict;
mod expansion_budget;
mod expansion_error;
mod lookup_restriction;
mod memo_scope;
mod resolve_verdict;
mod stack_window;
mod visit_error;
mod visit_stack;

pub use cycle_verdict::CycleVerdict;
pub use expansion_budget::ExpansionBudget;
pub use expansion_error::ExpansionError;
pub use lookup_restriction::LookupRestriction;
pub use memo_scope::MemoScope;
pub use resolve_verdict::ResolveVerdict;
pub use stack_window::StackWindow;
pub use visit_error::VisitError;
pub use visit_stack::VisitStack;
