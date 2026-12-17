// SPDX-License-Identifier: Apache-2.0
#![no_std]

//! Decisions shared by the collector and the publication gate.

/// Every input needs one owner and matching raw and indexed build IDs.
pub fn aligned(unique_owner: bool, raw_matches: bool, index_matches: bool) -> bool {
  unique_owner && raw_matches && index_matches
}

/// Process success alone cannot certify a coverage export.
pub fn accept(complete: bool, reconciled: bool, mismatch: bool, aborted: bool) -> bool {
  complete && reconciled && !mismatch && !aborted
}

/// Apply to presence and hit bits independently, including missed lines.
pub fn union(left: bool, right: bool) -> bool {
  left || right
}

/// A single closure declared at a macro site can have many caller paths.
pub fn shared_site(macro_body: bool, one_closure: bool, closure_instance: bool) -> bool {
  macro_body && one_closure && closure_instance
}
