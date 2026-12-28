// SPDX-License-Identifier: Apache-2.0

//! Gateway hub that forwards messages between the registered devices.

use std::{collections::BTreeMap, io, mem};

use fraktor_edge_kernel::{
  message::{EdgeActorId, EdgeMessage, EdgeTellOutcome},
  EdgeGatewaySession,
};
use fraktor_edge_kernel_domain::{offline::EdgeOfflinePolicy, session::EdgeSessionState, EdgeProfile};

use super::MemoryLink;

/// Hub with one [`EdgeGatewaySession`] per device. A device sends to another one by its
/// [`EdgeActorId`], and never talks to it directly.
///
/// The sessions outlive the connections, so messages for an offline device wait in the hub.
#[derive(Debug, Default)]
pub struct EdgeHub {
  spokes: BTreeMap<EdgeActorId, EdgeGatewaySession<MemoryLink>>,
  dead_letters: Vec<EdgeMessage>,
}

impl EdgeHub {
  /// Registers the device `id`, which may connect later. Registering it again changes nothing.
  pub fn register(&mut self, id: EdgeActorId, profile: EdgeProfile, policy: EdgeOfflinePolicy) {
    self.spokes.entry(id).or_insert_with(|| EdgeGatewaySession::new(profile, policy));
  }

  /// Returns the session state of the device `id`, or `None` if it is not registered.
  #[must_use]
  pub fn state(&self, id: EdgeActorId) -> Option<EdgeSessionState> {
    self.spokes.get(&id).map(EdgeGatewaySession::state)
  }

  /// Returns the number of messages that wait for the device `id`.
  #[must_use]
  pub fn queued_messages(&self, id: EdgeActorId) -> usize {
    self.spokes.get(&id).map_or(0, EdgeGatewaySession::queued_messages)
  }

  /// Uses `link` for the device `id` from now on, and sends the messages that wait for it.
  ///
  /// # Errors
  /// Returns [`io::ErrorKind::NotFound`] if the device is not registered. The link is then dropped.
  pub fn accept(&mut self, id: EdgeActorId, link: MemoryLink) -> io::Result<()> {
    let session = self.spokes.get_mut(&id).ok_or(io::ErrorKind::NotFound)?;
    let delivered = session.open(link);
    self.route(delivered).map(drop)
  }

  /// Takes the messages that have arrived from every device and forwards them. Returns the target
  /// and the outcome of each message for a registered device.
  ///
  /// # Errors
  /// Returns an error if a message is too large for its target.
  pub fn forward(&mut self) -> io::Result<Vec<(EdgeActorId, EdgeTellOutcome)>> {
    let delivered = self.spokes.values_mut().flat_map(EdgeGatewaySession::exchange).collect();
    self.route(delivered)
  }

  /// Disconnects every device, and returns the messages that reached none.
  #[must_use = "the returned messages are lost unless the caller reports them"]
  pub fn stop(mut self) -> Vec<EdgeMessage> {
    let mut undelivered = mem::take(&mut self.dead_letters);
    undelivered.extend(self.spokes.values_mut().flat_map(EdgeGatewaySession::stop));
    undelivered
  }

  fn route(&mut self, delivered: Vec<EdgeMessage>) -> io::Result<Vec<(EdgeActorId, EdgeTellOutcome)>> {
    let mut outcomes = Vec::new();
    for message in delivered {
      let target = message.target();
      let Some(session) = self.spokes.get_mut(&target) else {
        self.dead_letters.push(message);
        continue;
      };
      let outcome = session.tell(&message).map_err(io::Error::other)?;
      match &outcome {
        | EdgeTellOutcome::Sent | EdgeTellOutcome::Queued => {},
        | EdgeTellOutcome::QueuedAfterEviction(oldest) => self.dead_letters.push(oldest.clone()),
        | EdgeTellOutcome::Dropped => self.dead_letters.push(message),
      }
      outcomes.push((target, outcome));
    }
    Ok(outcomes)
  }
}
