// SPDX-License-Identifier: Apache-2.0

//! Cluster side: an actor system that runs the gateway.

use std::{future::Future, net::SocketAddr, time::Duration};

use fraktor_actor::adaptor::{spawn_system, SpawnedActorSystem};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{configuration::LoggingSettings, ActorSystem},
    dead_letter::DeadLetter,
    logging::LogLevel,
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, PoisonPill, Props,
  },
  event::EventClass,
  message::Message,
  pattern::AskError,
  timing::timeout::Timeout,
};
use fraktor_edge_adaptor_tokio::{
  hub::{EdgeDeviceId, LookupDevice, TokioEdgeHub},
  TokioEdgeGateway,
};
use fraktor_edge_kernel::message::{EdgeActorId, EdgeMessage};
use fraktor_edge_kernel_domain::{offline::EdgeOfflinePolicy, EdgeProfile};
use tokio::{
  net::{TcpListener, TcpStream},
  runtime::Handle,
  sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender},
  time::sleep,
};

use crate::test_time::{dilated, within_deadline};

/// Name under which the hub of [`Host::start_hub`] knows every device.
const DEVICE: &str = "device";

/// Hands edge messages, and those inside dead letters, to the test.
struct Collector(UnboundedSender<EdgeMessage>);

impl Collector {
  fn spawn(system: &mut ActorSystem) -> (ActorRef, UnboundedReceiver<EdgeMessage>) {
    let (sender, receiver) = unbounded_channel();
    (system.actor_of(Props::new(move || Self(sender.clone()))), receiver)
  }
}

impl Actor for Collector {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let told = message.downcast_ref::<DeadLetter>().map_or(&message, DeadLetter::message);
    if let Some(edge_message) = told.downcast_ref::<EdgeMessage>() {
      self.0.send(edge_message.clone()).expect("the test still listens");
    }
    Ok(())
  }
}

fn ask_timeout() -> Timeout {
  Timeout::new(dilated(Duration::from_secs(5)))
}

pub(crate) struct Host {
  pub(crate) address: SocketAddr,
  system: SpawnedActorSystem,
  /// Recipe of the gateway, which may outlive it.
  _recipe: Props,
  gateway: ActorRef,
  receiver: ActorRef,
  messages: UnboundedReceiver<EdgeMessage>,
  dead_letters: UnboundedReceiver<EdgeMessage>,
}

impl Host {
  /// Starts a gateway with the constrained profile on a free port.
  pub(crate) async fn start(name: &str, policy: EdgeOfflinePolicy) -> Self {
    Self::start_actor(name, |listener, receiver| {
      TokioEdgeGateway::new(listener, Handle::current(), EdgeProfile::constrained(), policy, receiver).into_props()
    })
    .await
  }

  /// Starts a hub in place of the gateway. See [`Self::use_proxy`].
  pub(crate) async fn start_hub(name: &str, policy: EdgeOfflinePolicy) -> Self {
    Self::start_actor(name, |listener, receiver| {
      TokioEdgeHub::new(Handle::current(), EdgeProfile::constrained(), policy, receiver)
        .with_tcp_listener(listener)
        .with_authenticator(|_| EdgeDeviceId::new(DEVICE))
        .into_props()
    })
    .await
  }

  async fn start_actor(name: &str, recipe: impl FnOnce(TcpListener, ActorRef) -> Props) -> Self {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let address = listener.local_addr().expect("address");
    let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
    let (system, (recipe, gateway, receiver, messages, dead_letters)) =
      spawn_system(&Handle::current(), name, setup, |system| {
        let (receiver, messages) = Collector::spawn(system);
        let (listener_of_losses, dead_letters) = Collector::spawn(system);
        system.event_stream().subscribe(Some(listener_of_losses), EventClass::of::<DeadLetter>());
        let recipe = recipe(listener, receiver.clone());
        (recipe.clone(), system.actor_of(recipe), receiver, messages, dead_letters)
      });
    Self { address, system, _recipe: recipe, gateway, receiver, messages, dead_letters }
  }

  /// Talks to the proxy of the connected device from now on, instead of to the hub.
  pub(crate) async fn use_proxy(&mut self) {
    let device = EdgeDeviceId::new(DEVICE).expect("a name");
    let found = self.gateway.ask_with_timeout(LookupDevice::new(device), ask_timeout()).await.expect("the hub answers");
    let proxy = found.downcast_ref::<Option<ActorRef>>().expect("the answer to a lookup").clone();
    self.gateway = proxy.expect("the device is connected");
  }

  /// Asks the device at once, and returns the reply to wait for.
  pub(crate) fn ask(&self, message: EdgeMessage) -> impl Future<Output = EdgeMessage> {
    let reply = self.gateway.ask_with_timeout(message, ask_timeout());
    async { reply.await.expect("a reply").downcast_ref::<EdgeMessage>().expect("an edge message").clone() }
  }

  /// Asks the device, and returns once nobody waits for the reply any more.
  pub(crate) async fn ask_in_vain(&self, message: EdgeMessage) {
    let reply = self.gateway.ask_with_timeout(message, Timeout::new(dilated(Duration::from_millis(20))));
    let failure = within_deadline("the ask to time out", reply).await.expect_err("the device does not answer in time");
    assert!(matches!(failure, AskError::AskTimedOut(_)), "the ask timed out, but failed with {failure:?}");
  }

  pub(crate) fn tell(&self, message: EdgeMessage) {
    self.gateway.tell(message, self.gateway.no_sender());
  }

  pub(crate) async fn received(&mut self) -> EdgeMessage {
    within_deadline("a message from the device", self.messages.recv()).await.expect("the receiver runs")
  }

  pub(crate) async fn dead_letter(&mut self) -> EdgeMessage {
    within_deadline("a dead letter", self.dead_letters.recv()).await.expect("the listener runs")
  }

  /// Waits until the gateway has handled all it was told, and returns how many messages have since
  /// arrived from the device and how many have become dead letters.
  pub(crate) async fn settle(&mut self) -> (usize, usize) {
    // No frame has room for this message, so the gateway answers it at once with a dead letter.
    let marker = EdgeMessage::new(EdgeActorId::new(0), vec![0; EdgeProfile::constrained().max_frame_bytes().into()]);
    self.tell(marker.clone());
    let mut lost = 0;
    while self.dead_letter().await != marker {
      lost += 1;
    }
    self.receiver.tell(marker.clone(), self.receiver.no_sender());
    let mut delivered = 0;
    while self.received().await != marker {
      delivered += 1;
    }
    (delivered, lost)
  }

  pub(crate) async fn raw_connection(&self) -> TcpStream {
    within_deadline("a connection", TcpStream::connect(self.address)).await.expect("connect")
  }

  pub(crate) async fn stop_gateway(&self) {
    self.gateway.tell(PoisonPill, self.gateway.no_sender());
    within_deadline("the gateway to stop", async {
      while !self.gateway.is_terminated() {
        sleep(dilated(Duration::from_millis(5))).await;
      }
    })
    .await;
  }

  pub(crate) async fn expect_refused_connection(&self) {
    within_deadline("the listener to close", async {
      while TcpStream::connect(self.address).await.is_ok() {
        sleep(dilated(Duration::from_millis(5))).await;
      }
    })
    .await;
  }

  pub(crate) async fn shutdown(self) {
    let terminated = within_deadline("the actor system to stop", self.system.shutdown()).await;
    assert!(terminated.is_ok(), "the actor system stops cleanly");
  }
}
