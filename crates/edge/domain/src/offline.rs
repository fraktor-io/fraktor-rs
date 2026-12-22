// SPDX-License-Identifier: Apache-2.0

//! Decisions about messages told while a session cannot send them.

mod edge_offline_policy;
mod edge_outbound_decision;

pub use edge_offline_policy::EdgeOfflinePolicy;
pub use edge_outbound_decision::EdgeOutboundDecision;
