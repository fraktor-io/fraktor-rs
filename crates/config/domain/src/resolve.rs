// SPDX-License-Identifier: Apache-2.0

//! Pure substitution-resolution cycle detection, lookup verdicts, expansion budgets (#1012), the layers that a
//! self-reference reads (#1015), the field in which a copied value is evaluated (#3541, #3568), and the places at which a
//! substitution of an included document is looked up (#1021).

mod around_layer;
mod copy_form;
mod cycle_cut;
mod cycle_end;
mod cycle_verdict;
mod expansion_budget;
mod expansion_error;
mod field_outcome;
mod lookup_place;
mod lookup_step;
mod lookup_visibility;
mod named_field;
mod object_carriers;
pub mod omission;
mod path_walk;
mod reference_chain;
mod reference_visits;
mod resolve_verdict;
mod stack_exhaustion;
mod stack_scope;
mod stack_window;
mod visit_error;
mod visit_stack;

pub use around_layer::AroundLayer;
pub use copy_form::CopyForm;
pub use cycle_cut::CycleCut;
pub use cycle_end::CycleEnd;
pub use cycle_verdict::CycleVerdict;
pub use expansion_budget::ExpansionBudget;
pub use expansion_error::ExpansionError;
pub use field_outcome::FieldOutcome;
pub use lookup_place::LookupPlace;
pub use lookup_step::LookupStep;
pub use lookup_visibility::LookupVisibility;
pub use named_field::NamedField;
pub use object_carriers::ObjectCarriers;
pub use path_walk::PathWalk;
pub use reference_chain::ReferenceChain;
pub use reference_visits::ReferenceVisits;
pub use resolve_verdict::ResolveVerdict;
pub use stack_exhaustion::StackExhaustion;
pub use stack_scope::StackScope;
pub use stack_window::StackWindow;
pub use visit_error::VisitError;
pub use visit_stack::VisitStack;
