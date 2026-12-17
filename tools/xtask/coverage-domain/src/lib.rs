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

/// LLVM prints a count of at least 10^18 with the `E` suffix. No test run
/// increments a counter that often, so such a count is a negative counter
/// expression that LLVM wrapped modulo 2^64. Rustc derives some counters as
/// differences, and a panic unwinding out of a call can leave the subtrahend
/// larger than the minuend.
pub fn wrapped(decimal_exponent: u32) -> bool {
  decimal_exponent >= 18
}

/// The file view adds every instance's count modulo 2^64, so a wrapped
/// instance can cancel a real hit there. Both views must still list the same
/// lines, and their hit bits must match unless a wrapped count covers the line.
pub fn lines_agree(file: Option<bool>, function: Option<bool>, wrapped: bool) -> bool {
  match file {
    | Some(file_hit) => match function {
      | Some(function_hit) => wrapped || file_hit == function_hit,
      | None => false,
    },
    | None => match function {
      | Some(_) => false,
      | None => true,
    },
  }
}
