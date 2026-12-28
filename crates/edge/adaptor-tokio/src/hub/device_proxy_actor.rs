// SPDX-License-Identifier: Apache-2.0

//! Per-device proxy actor spawned by [`super::hub_actor::HubActor`].

use std::sync::{
  atomic::{AtomicU64, Ordering},
  Arc,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    dead_letter::DeadLetter,
    supervision::{ActorError, FailureCause},
    Actor, ActorContext,
  },
  message::Message,
};
use fraktor_edge_kernel::{
  message::{EdgeMessage, EdgeTellOutcome},
  EdgeGatewaySession,
};
use fraktor_edge_kernel_domain::{offline::EdgeOfflinePolicy, EdgeProfile};

use super::EdgeDisconnectPolicy;
use crate::{
  link::{LinkEvent, TokioEdgeLink},
  pending_asks::PendingAsks,
};

/// Request of a proxy without a connection to be stopped by the hub.
///
/// The proxy does not stop itself, because the hub may have promised it to a connection whose link has
/// not arrived yet.
pub(crate) struct ProxyRetire {
  /// Number of links that the proxy had been offered.
  pub(crate) opened: u64,
}

/// Child actor standing for one authenticated edge device inside [`super::TokioEdgeHub`].
pub(crate) struct DeviceProxyActor {
  session: EdgeGatewaySession<TokioEdgeLink>,
  receiver: ActorRef,
  disconnect_policy: EdgeDisconnectPolicy,
  pending_asks: PendingAsks,
  ever_connected: bool,
  /// Number of links that this proxy has been offered. It outlives a restart, as the hub's count does.
  opened: Arc<AtomicU64>,
}

impl DeviceProxyActor {
  pub(crate) fn new(
    profile: EdgeProfile,
    offline_policy: EdgeOfflinePolicy,
    receiver: ActorRef,
    disconnect_policy: EdgeDisconnectPolicy,
    opened: Arc<AtomicU64>,
  ) -> Self {
    Self {
      session: EdgeGatewaySession::new(profile, offline_policy),
      receiver,
      disconnect_policy,
      pending_asks: PendingAsks::default(),
      ever_connected: false,
      opened,
    }
  }

  fn on_link_event(&mut self, event: LinkEvent, context: &ActorContext<'_>) {
    if let Some(link) = self.session.link_mut() {
      link.start_turn();
    }
    // A message can answer only what was sent before it arrived.
    let sent = self.pending_asks.sent(self.session.queued_messages());
    let (delivered, offered) = match event {
      | LinkEvent::Opened(mut link, _offer) => {
        self.opened.fetch_add(1, Ordering::Relaxed);
        link.start_turn();
        let offered = link.waker();
        (self.session.open(link), Some(offered))
      },
      | LinkEvent::Ready => (self.session.exchange(), None),
    };
    self.deliver(delivered, sent, context);
    // The messages above came over the earlier connection.
    if offered.is_some_and(|offered| self.session.link_mut().is_some_and(|link| link.is_woken_by(&offered))) {
      self.pending_asks.begin_connection(sent);
    }
    let connected = self.session.is_connected();
    self.ever_connected |= connected;
    if !connected && (self.disconnect_policy == EdgeDisconnectPolicy::StopProxy || !self.ever_connected) {
      let retire = ProxyRetire { opened: self.opened.load(Ordering::Relaxed) };
      context.parent().tell(retire, context.self_ref());
    }
  }

  fn deliver(&mut self, delivered: Vec<EdgeMessage>, sent: u64, context: &ActorContext<'_>) {
    for message in delivered {
      match self.pending_asks.take_answered(message.target(), sent) {
        | Some(waiter) => waiter.tell(message, context.self_ref()),
        | None => self.receiver.tell(message, context.self_ref()),
      }
    }
  }

  fn forward(&mut self, message: &EdgeMessage, context: &ActorContext<'_>) {
    let sender = context.sender();
    match self.session.tell(message) {
      | Ok(EdgeTellOutcome::Sent | EdgeTellOutcome::Queued) => self.pending_asks.accept(message.target(), sender),
      | Ok(EdgeTellOutcome::QueuedAfterEviction(evicted)) => {
        self.pending_asks.accept(message.target(), sender);
        self.pending_asks.evict(self.session.queued_messages());
        dead_letter(evicted, context);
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
