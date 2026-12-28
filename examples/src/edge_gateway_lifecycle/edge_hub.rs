// SPDX-License-Identifier: Apache-2.0

//! Gateway hub that forwards messages between the registered devices.

use std::{collections::BTreeMap, io, mem};

use fraktor_edge_kernel::{
  message::{EdgeActorId, EdgeMessage, EdgeTellOutcome},
  EdgeGatewaySession,
};
use fraktor_edge_kernel_domain::{offline::EdgeOfflinePolicy, session::EdgeSessionState, EdgeProfile};
use fraktor_edge_port::EdgeLinkPort;

use super::MemoryLink;

/// Hub with one [`EdgeGatewaySession`] per device. A device sends to another one by its
/// [`EdgeActorId`], and never talks to it directly.
///
/// The sessions outlive the connections, so messages for an offline device wait in the hub.
#[derive(Debug, Default)]
pub struct EdgeHub {
  spokes: BTreeMap<EdgeActorId, EdgeGatewaySession<MemoryLink>>,
  /// Messages that no device gets, which [`Self::stop`] returns.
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
    self.route(delivered);
    Ok(())
  }

  /// Takes the messages that have arrived from every device and forwards them. Returns the target
  /// and the outcome of each message that its target can take.
  ///
  /// A message for an unregistered device, or one too large for its target, has no outcome. It goes
  /// to the dead letters, and the messages after it are still forwarded.
  pub fn forward(&mut self) -> Vec<(EdgeActorId, EdgeTellOutcome)> {
    let delivered = self.spokes.values_mut().flat_map(EdgeGatewaySession::exchange).collect();
    self.route(delivered)
  }

  /// Disconnects every device, and returns the messages that reached none. These include the messages
  /// that have arrived but were not forwarded.
  #[must_use = "the returned messages are lost unless the caller reports them"]
  pub fn stop(mut self) -> Vec<EdgeMessage> {
    let mut undelivered = mem::take(&mut self.dead_letters);
    for session in self.spokes.values_mut() {
      // A closed link takes no more frames, so the exchange cannot send a message that waits.
      if let Some(link) = session.link_mut() {
        link.close();
      }
      undelivered.extend(session.exchange());
      undelivered.extend(session.stop());
    }
    undelivered
  }

  fn route(&mut self, delivered: Vec<EdgeMessage>) -> Vec<(EdgeActorId, EdgeTellOutcome)> {
    let mut outcomes = Vec::new();
    for message in delivered {
      let target = message.target();
      let Some(session) = self.spokes.get_mut(&target) else {
        self.dead_letters.push(message);
        continue;
      };
      let Ok(outcome) = session.tell(&message) else {
        self.dead_letters.push(message);
        continue;
      };
      match &outcome {
        | EdgeTellOutcome::Sent | EdgeTellOutcome::Queued => {},
        | EdgeTellOutcome::QueuedAfterEviction(oldest) => self.dead_letters.push(oldest.clone()),
        | EdgeTellOutcome::Dropped => self.dead_letters.push(message),
      }
      outcomes.push((target, outcome));
    }
    outcomes
  }
}
