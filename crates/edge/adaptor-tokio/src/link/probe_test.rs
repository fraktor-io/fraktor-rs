// SPDX-License-Identifier: Apache-2.0

//! Actor that shows a test what the connection tasks tell the gateway actor.

use fraktor_actor::adaptor::TokioRuntimeSetup;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{configuration::LoggingSettings, ActorSystem},
    logging::{LogClass, LogLevel, LogPublisher},
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  message::Message,
};
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender};

use super::{LinkEvent, LinkWaker, SystemEnd};

/// Forwards each event, and `None` for the marker of [`Probe::events_so_far`].
struct Forwarder(UnboundedSender<Option<LinkEvent>>);

impl Actor for Forwarder {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.0.send(message.try_into_inner::<LinkEvent>().ok()).map_err(|_| ActorError::message("the test has ended"))
  }

  fn retains_message_during_receive(&self) -> bool {
    false
  }
}

pub(crate) struct Probe {
  actor: ActorRef,
  events: UnboundedReceiver<Option<LinkEvent>>,
  end: SystemEnd,
  system: ActorSystem,
}

impl Probe {
  pub(crate) fn start(name: &str) -> Self {
    let (sender, events) = unbounded_channel();
    let setup = ActorSystemSetup::empty()
      .and(LoggingSettings::defaults().with_log_level(LogLevel::Off))
      .with_setup(TokioRuntimeSetup::current());
    let mut system = ActorSystem::create_with_setup(name, setup).expect("the system starts");
    let end = SystemEnd::of(&system.downgrade()).expect("the system runs");
    let actor = system.actor_of(Props::new(move || Forwarder(sender.clone())));
    Self { actor, events, end, system }
  }

  pub(crate) fn actor(&self) -> &ActorRef {
    &self.actor
  }

  pub(crate) fn system_end(&self) -> SystemEnd {
    self.end.clone()
  }

  pub(crate) fn log(&self) -> LogPublisher {
    LogPublisher::new(&self.system.event_stream(), "probe", LogClass::ACTOR)
  }

  pub(crate) fn waker(&self) -> LinkWaker {
    LinkWaker::new(self.actor.downgrade())
  }

  /// Returns the events that were told before this call.
  pub(crate) async fn events_so_far(&mut self) -> Vec<LinkEvent> {
    self.actor.tell((), self.actor.no_sender());
    let mut events = Vec::new();
    while let Some(event) = self.next().await {
      events.push(event);
    }
    events
  }

  /// Waits for the next event.
  pub(crate) async fn next(&mut self) -> Option<LinkEvent> {
    self.events.recv().await.expect("the probe runs")
  }

  pub(crate) async fn stop(self) {
    self.system.terminate().await.expect("the system ends");
  }
}
