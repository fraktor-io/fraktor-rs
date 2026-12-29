// SPDX-License-Identifier: Apache-2.0

//! Whether a reference closes a cycle and what it resolves to.

mod back_reference;
mod copied_entry;
mod copied_reading;
mod cycle_end;
mod reference_visits;
mod whole_reading;

pub use back_reference::BackReference;
pub use copied_entry::CopiedEntry;
pub use copied_reading::CopiedReading;
pub use cycle_end::CycleEnd;
pub use reference_visits::ReferenceVisits;
pub use whole_reading::WholeReading;
