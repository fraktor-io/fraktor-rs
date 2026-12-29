// SPDX-License-Identifier: Apache-2.0

//! Whether a reference closes a cycle and what it resolves to.

mod cycle_end;
mod reference_visits;

pub use cycle_end::CycleEnd;
pub use reference_visits::ReferenceVisits;
