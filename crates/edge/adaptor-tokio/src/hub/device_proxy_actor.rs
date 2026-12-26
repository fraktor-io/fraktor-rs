// SPDX-License-Identifier: Apache-2.0

//! Per-device proxy actor spawned by [`super::hub_actor::HubActor`].

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    dead_letter::DeadLetter,
    supervision::{ActorError, FailureCause},
    Actor, ActorContext,
  },
  message::Message,
};
use fraktor_edge_domain::{offline::EdgeOfflinePolicy, EdgeProfile};
use fraktor_edge_kernel::{
  message::{EdgeMessage, EdgeTellOutcome},
  EdgeGatewaySession,
};

use super::EdgeDisconnectPolicy;
use crate::{
  link::{LinkEvent, TokioEdgeLink},
  pending_asks::PendingAsks,
};

/// Child actor standing for one authenticated edge device inside [`super::TokioEdgeHub`].
pub(crate) struct DeviceProxyActor {
  session: EdgeGatewaySession<TokioEdgeLink>,
  receiver: ActorRef,
  disconnect_policy: EdgeDisconnectPolicy,
  pending_asks: PendingAsks,
  ever_connected: bool,
}

impl DeviceProxyActor {
  pub(crate) fn new(
    profile: EdgeProfile,
    offline_policy: EdgeOfflinePolicy,
    receiver: ActorRef,
    disconnect_policy: EdgeDisconnectPolicy,
  ) -> Self {
    Self {
      session: EdgeGatewaySession::new(profile, offline_policy),
      receiver,
      disconnect_policy,
      pending_asks: PendingAsks::new(profile),
      ever_connected: false,
    }
  }

  fn on_link_event(&mut self, event: LinkEvent, context: &mut ActorContext<'_>) {
    let was_connected = self.session.is_connected();
    if let Some(link) = self.session.link_mut() {
      link.start_turn();
    }
    let opened = matches!(event, LinkEvent::Opened(..));
    let delivered = match event {
      | LinkEvent::Opened(mut link, _offer) => {
        link.start_turn();
        self.session.open(link)
      },
      | LinkEvent::Ready => self.session.exchange(),
    };
    if self.session.is_connected() {
      self.ever_connected = true;
    }
    self.deliver(delivered, context);
    let initial_handshake_failed = opened && !self.ever_connected && !self.session.is_connected();
    let disconnected_under_stop =
      self.disconnect_policy == EdgeDisconnectPolicy::StopProxy && was_connected && !self.session.is_connected();
    if initial_handshake_failed || disconnected_under_stop {
      context.stop(&context.self_ref());
    }
  }

  fn deliver(&mut self, delivered: Vec<EdgeMessage>, context: &ActorContext<'_>) {
    for message in delivered {
      match self.pending_asks.take_live(message.target()) {
        | Some(waiter) => waiter.tell(message, context.self_ref()),
        | None => self.receiver.tell(message, context.self_ref()),
      }
    }
  }

  fn forward(&mut self, message: &EdgeMessage, context: &ActorContext<'_>) {
    let sender = context.sender();
    match self.session.tell(message) {
      | Ok(EdgeTellOutcome::Sent | EdgeTellOutcome::Queued) => {
        self.pending_asks.register_if_ask(message.target(), sender);
      },
      | Ok(EdgeTellOutcome::QueuedAfterEviction(evicted)) => {
        dead_letter(evicted, context);
        self.pending_asks.register_if_ask(message.target(), sender);
      },
      | Ok(EdgeTellOutcome::Dropped) | Err(_) => {
        let letter = DeadLetter::new(message.clone(), sender, context.self_ref());
        context.dead_letters().tell(letter, context.dead_letters());
      },
    }
  }

  fn end(&mut self, context: &ActorContext<'_>) {
    self.pending_asks.clear();
    for message in self.session.stop() {
      dead_letter(message, context);
    }
  }
}

fn dead_letter(message: EdgeMessage, context: &ActorContext<'_>) {
  let letter = DeadLetter::new(message, context.dead_letters(), context.self_ref());
  context.dead_letters().tell(letter, context.dead_letters());
}

impl Actor for DeviceProxyActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.try_into_inner::<LinkEvent>() {
      | Ok(event) => self.on_link_event(event, context),
      | Err(message) => match message.downcast_ref::<EdgeMessage>() {
        | Some(told) => self.forward(told, context),
        | None => context.unhandled(message),
      },
    }
    Ok(())
  }

  fn retains_message_during_receive(&self) -> bool {
    false
  }

  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    _reason: &FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.end(context);
    Ok(())
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.end(context);
    Ok(())
  }
}
