// SPDX-License-Identifier: Apache-2.0

//! Actor messages carried by an edge session.

mod edge_actor_id;
mod edge_message;
mod edge_tell_outcome;

pub use edge_actor_id::EdgeActorId;
pub use edge_message::EdgeMessage;
pub use edge_tell_outcome::EdgeTellOutcome;
