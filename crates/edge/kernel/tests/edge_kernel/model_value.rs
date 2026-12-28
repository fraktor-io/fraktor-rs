// SPDX-License-Identifier: Apache-2.0

//! Translates between the values of the specs and the values of the public API.

use std::{io, result};

use fraktor_edge_kernel::message::EdgeMessage;
use fraktor_edge_kernel_domain::{offline::EdgeOfflinePolicy, session::EdgeSessionState};
use fraktor_edge_port::EdgeLinkError;
use fraktor_testkit_itf::replay::StepView;
use quint_connect::Result;
use serde::Deserialize;

/// Fails the replay with `expectation` unless `holds`.
pub(crate) fn check(holds: bool, expectation: &str) -> Result {
  if holds {
    Ok(())
  } else {
    Err(io::Error::other(format!("violated: {expectation}")).into())
  }
}

/// Reads the value that the step picked for `name`.
pub(crate) fn integer_pick(step: &dyn StepView, name: &str) -> Result<u16> {
  let pick = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(u16::deserialize(pick.clone())?)
}

/// Reads the offline policy that `init` picked.
pub(crate) fn policy_pick(step: &dyn StepView) -> Result<EdgeOfflinePolicy> {
  let pick = step.nondet_pick("chosen").ok_or_else(|| io::Error::other("`init` picks no policy"))?;
  match String::deserialize(pick.clone())?.as_str() {
    | "dropNewest" => Ok(EdgeOfflinePolicy::DropNewest),
    | "dropOldest" => Ok(EdgeOfflinePolicy::DropOldest),
    | other => Err(io::Error::other(format!("unknown policy `{other}`")).into()),
  }
}

/// Reads the number that the drivers put into a message.
pub(crate) fn message_number(message: &EdgeMessage) -> Result<u32> {
  Ok(u32::from_be_bytes(message.payload().try_into()?))
}

/// Names the outcome of handling a repeated frame as the specs do.
pub(crate) const fn repetition_outcome(outcome: result::Result<(), EdgeLinkError>) -> &'static str {
  match outcome {
    | Ok(()) => "acknowledged",
    | Err(EdgeLinkError::DuplicateFrame) => "duplicate",
    | Err(EdgeLinkError::MalformedFrame) => "malformed",
    | Err(_) => "failed",
  }
}

/// Names a session state as the specs do.
pub(crate) fn state_name(state: EdgeSessionState) -> String {
  format!("{state:?}").to_lowercase()
}
