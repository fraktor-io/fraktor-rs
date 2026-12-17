// SPDX-License-Identifier: Apache-2.0
use crate::{decide, Input};
use alloc::string::String;
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Status(pub &'static str, pub String);
pub fn unknown() -> Status {
  unavailable(Input::Transient, false)
}
pub fn unavailable(input: Input, blocked: bool) -> Status {
  let state = decide(input, blocked, false).state();
  let reason = match state {
    | "failure" => "Review evidence incomplete, blocker retained",
    | "error" => "Readiness unavailable: permission or response contract violation",
    | _ => "Readiness pending, awaiting fresh evidence",
  };
  Status(state, reason.into())
}
