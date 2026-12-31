// SPDX-License-Identifier: Apache-2.0

//! Actor that stands for one edge device.

use std::mem;

use fraktor_actor_kernel::kernel::{
  actor::{
    dead_letter::DeadLetter,
    logging::LogPublisher,
    supervision::{ActorError, FailureCause},
    Actor, ActorContext,
  },
  message::Message,
};
use fraktor_edge_kernel::{
  message::{EdgeMessage, EdgeTellOutcome},
  EdgeGatewaySession,
};
use tokio::task::JoinSet;

use crate::{
  link::{LinkEvent, LinkServer, SystemEnd, TokioEdgeLink},
  pending_asks::PendingAsks,
  TokioEdgeGateway,
};

/// Actor around an [`EdgeGatewaySession`]. It alone owns the session, so no lock is needed.
pub(crate) struct GatewayActor {
  gateway: TokioEdgeGateway,
  session: EdgeGatewaySession<TokioEdgeLink>,
  pending_asks: PendingAsks,
  server: JoinSet<()>,
}

impl GatewayActor {
  pub(crate) fn new(gateway: TokioEdgeGateway) -> Self {
    let session = EdgeGatewaySession::new(gateway.profile, gateway.offline_policy);
    Self { gateway, session, pending_asks: PendingAsks::default(), server: JoinSet::new() }
  }

  fn on_link_event(&mut self, event: LinkEvent, context: &ActorContext<'_>) {
    if let Some(link) = self.session.link_mut() {
      link.start_turn();
    }
    // A message can answer only what was sent before it arrived.
    let sent = self.pending_asks.sent(self.session.queued_messages());
    let (delivered, offered) = match event {
      | LinkEvent::Opened(mut link, _offer) => {
        link.start_turn();
        let offered = link.waker();
        (self.session.open(link), Some(offered))
      },
      | LinkEvent::Ready => (self.session.exchange(), None),
    };
    for message in delivered {
      match self.pending_asks.take_answered(message.target(), sent) {
        | Some(waiter) => waiter.tell(message, context.self_ref()),
        | None => self.gateway.receiver.tell(message, context.self_ref()),
      }
    }
    // The messages above came over the earlier connection.
    if offered.is_some_and(|offered| self.session.link_mut().is_some_and(|link| link.is_woken_by(&offered))) {
      self.pending_asks.begin_connection(sent);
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

  /// Accepts no more connections, gives the current one up, and reports the messages that were never
  /// sent. A connection that only finishes its writes goes on without the actor.
  fn end(&mut self, context: &ActorContext<'_>) {
    drop(mem::take(&mut self.server));
    self.pending_asks.clear();
    for message in self.session.stop() {
      dead_letter(message, context);
    }
  }
}

/// Reports a message whose sender is no longer known.
fn dead_letter(message: EdgeMessage, context: &ActorContext<'_>) {
  let letter = DeadLetter::new(message, context.dead_letters(), context.self_ref());
  context.dead_letters().tell(letter, context.dead_letters());
}

impl Actor for GatewayActor {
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

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let gateway = &self.gateway;
    let listener =
      gateway.listener.lend().ok_or_else(|| ActorError::message("the listener of the gateway is closed"))?;
    let system = SystemEnd::of(&context.system()).map_err(|error| ActorError::message(error.to_string()))?;
    let actor = context.self_ref().downgrade();
    let log = LogPublisher::for_actor(context);
    let server = LinkServer::new(listener, gateway.mode.clone(), gateway.profile, actor, system, log);
    self.server.spawn_on(server.run(), &gateway.executor);
    Ok(())
  }

  /// Keeps the listener for the next instance.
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
    self.gateway.listener.close();
    self.end(context);
    Ok(())
  }
}
