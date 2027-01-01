// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use fraktor_actor::adaptor::TokioRuntimeSetup;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{configuration::LoggingSettings, ActorSystem},
    logging::LogLevel,
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  message::Message,
};
use fraktor_edge_domain::{offline::EdgeOfflinePolicy, EdgeProfile};
use fraktor_edge_port::frame::{EdgeFrame, EdgeFrameKind};
use tokio::{
  net::TcpListener,
  runtime::Handle,
  sync::{
    mpsc::{channel, unbounded_channel, Sender, UnboundedReceiver, UnboundedSender},
    oneshot, Semaphore,
  },
};

use super::{
  super::{EdgeDeviceEvent, EdgeDeviceId, EdgeDisconnectPolicy, TokioEdgeHub},
  HubAttach,
};
use crate::link::{LinkEvent, LinkWaker, OutboundQueue, QueuedFrame, TokioEdgeLink};

const PROFILE: EdgeProfile = EdgeProfile::constrained();

/// Hands the events of the hub to the test.
struct Observer(UnboundedSender<EdgeDeviceEvent>);

impl Actor for Observer {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(event) = message.downcast_ref::<EdgeDeviceEvent>() {
      self.0.send(event.clone()).map_err(|_| ActorError::message("the test has ended"))?;
    }
    Ok(())
  }
}

/// Hub whose connection tasks are played by the test.
struct Fixture {
  hub: ActorRef,
  events: UnboundedReceiver<EdgeDeviceEvent>,
  system: ActorSystem,
}

impl Fixture {
  async fn start(name: &str, policy: EdgeDisconnectPolicy) -> Self {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let (sender, events) = unbounded_channel();
    let setup = ActorSystemSetup::empty()
      .and(LoggingSettings::defaults().with_log_level(LogLevel::Off))
      .with_setup(TokioRuntimeSetup::current());
    let mut system = ActorSystem::create_with_setup(name, setup).expect("the system starts");
    let observer = system.actor_of(Props::new(move || Observer(sender.clone())));
    let hub = TokioEdgeHub::new(Handle::current(), PROFILE, EdgeOfflinePolicy::DropNewest, observer.clone())
      .with_tcp_listener(listener)
      .with_disconnect_policy(policy)
      .with_event_listener(observer);
    let hub = system.actor_of(hub.into_props());
    Self { hub, events, system }
  }

  /// Asks for the proxy of the device, as a connection that has greeted does.
  async fn attach(&self) -> ActorRef {
    let device_id = EdgeDeviceId::new("device").expect("a name");
    let (reply, attached) = oneshot::channel();
    self.hub.tell(HubAttach { device_id, reply }, self.hub.no_sender());
    attached.await.expect("the hub answers").upgrade().expect("the hub holds the proxy")
  }

  /// Returns the proxy of the next event, and whether it has connected.
  async fn event(&mut self) -> (bool, ActorRef) {
    match self.events.recv().await.expect("the observer runs") {
      | EdgeDeviceEvent::Connected { proxy, .. } => (true, proxy),
      | EdgeDeviceEvent::Disconnected { proxy, .. } => (false, proxy),
    }
  }

  async fn stop(self) {
    self.system.terminate().await.expect("the system ends");
  }
}

/// Other end of a link that a proxy holds.
struct Connection {
  proxy: ActorRef,
  inbound: Sender<EdgeFrame>,
  outbound: UnboundedReceiver<QueuedFrame>,
  _given_up: oneshot::Receiver<()>,
}

impl Connection {
  /// Offers `proxy` a link whose first frame has `kind`.
  fn open(proxy: &ActorRef, kind: EdgeFrameKind) -> Self {
    let (inbound, received) = channel(8);
    inbound.try_send(EdgeFrame::new(1, kind, vec![0, 8, 0, 8])).expect("room");
    let (queue, outbound) = OutboundQueue::new(PROFILE);
    let (closed, given_up) = oneshot::channel();
    let waker = Arc::new(LinkWaker::new(proxy.downgrade()));
    let link = TokioEdgeLink::new(Arc::new(queue), received, closed, waker);
    let offer = Arc::new(Semaphore::new(1)).try_acquire_owned().expect("a free permit");
    proxy.tell(LinkEvent::Opened(link, offer), proxy.no_sender());
    Self { proxy: proxy.clone(), inbound, outbound, _given_up: given_up }
  }

  /// Returns the kind of the next frame for the device, or `None` once the proxy has dropped the link.
  async fn next(&mut self) -> Option<EdgeFrameKind> {
    self.outbound.recv().await.map(|(frame, _slot)| frame.kind())
  }

  /// Ends the connection from the side of the device.
  fn end(self) {
    drop(self.inbound);
    self.proxy.tell(LinkEvent::Ready, self.proxy.no_sender());
  }
}

#[tokio::test]
async fn a_proxy_keeps_running_for_a_connection_that_it_has_been_promised() {
  let mut fixture = Fixture::start("promised-connection", EdgeDisconnectPolicy::StopProxy).await;
  let proxy = fixture.attach().await;
  let mut first = Connection::open(&proxy, EdgeFrameKind::Handshake);
  assert_eq!(first.next().await, Some(EdgeFrameKind::HandshakeAck));

  assert_eq!(fixture.attach().await, proxy, "the first connection has not ended");
  first.end();
  let mut second = Connection::open(&proxy, EdgeFrameKind::Handshake);
  assert_eq!(second.next().await, Some(EdgeFrameKind::HandshakeAck), "the second connection is served");

  second.end();
  assert_eq!(fixture.event().await, (true, proxy.clone()));
  assert_eq!(fixture.event().await, (true, proxy.clone()));
  assert_eq!(fixture.event().await, (false, proxy), "no further connection is promised");
  fixture.stop().await;
}

#[tokio::test]
async fn a_failed_first_greeting_does_not_cost_the_next_connection() {
  let fixture = Fixture::start("failed-greeting", EdgeDisconnectPolicy::KeepProxy).await;
  let proxy = fixture.attach().await;
  assert_eq!(fixture.attach().await, proxy);
  let mut failed = Connection::open(&proxy, EdgeFrameKind::Data);
  let mut second = Connection::open(&proxy, EdgeFrameKind::Handshake);
  assert_eq!(failed.next().await, None, "no session was opened");
  assert_eq!(second.next().await, Some(EdgeFrameKind::HandshakeAck), "the second connection is served");
  fixture.stop().await;
}

#[tokio::test]
async fn a_proxy_stops_when_the_connection_that_it_waited_for_fails() {
  let mut fixture = Fixture::start("failed-reconnect", EdgeDisconnectPolicy::StopProxy).await;
  let proxy = fixture.attach().await;
  let mut first = Connection::open(&proxy, EdgeFrameKind::Handshake);
  assert_eq!(first.next().await, Some(EdgeFrameKind::HandshakeAck));
  assert_eq!(fixture.attach().await, proxy);
  first.end();
  let _failed = Connection::open(&proxy, EdgeFrameKind::Data);
  assert_eq!(fixture.event().await, (true, proxy.clone()));
  assert_eq!(fixture.event().await, (true, proxy.clone()));
  assert_eq!(fixture.event().await, (false, proxy));
  fixture.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_device_that_returns_at_once_always_gets_a_running_proxy() {
  let mut fixture = Fixture::start("quick-return", EdgeDisconnectPolicy::StopProxy).await;
  for round in 0..200 {
    let proxy = fixture.attach().await;
    let mut connection = Connection::open(&proxy, EdgeFrameKind::Handshake);
    assert_eq!(connection.next().await, Some(EdgeFrameKind::HandshakeAck), "round {round}");
    connection.end();
  }

  let mut running = None;
  for _ in 0..200 {
    loop {
      match fixture.event().await {
        | (true, proxy) => {
          assert!(running.is_none_or(|running| running == proxy), "the earlier proxy is reported first");
          running = Some(proxy);
          break;
        },
        | (false, proxy) => assert_eq!(running.take(), Some(proxy)),
      }
    }
  }
  fixture.stop().await;
}
