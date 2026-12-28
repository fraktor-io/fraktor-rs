// SPDX-License-Identifier: Apache-2.0

//! Devices that reach the gateway over `ws://` and `wss://`, alone and next to TCP and TLS devices.

use std::{net::SocketAddr, sync::Arc, time::Duration};

use fraktor_actor::adaptor::{spawn_system, SpawnedActorSystem};
use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, PoisonPill},
  timing::timeout::Timeout,
};
use fraktor_edge_adaptor_tokio::{
  hub::{EdgeDeviceId, TokioEdgeHub},
  TokioEdgeGateway,
};
use fraktor_edge_kernel::message::{EdgeActorId, EdgeMessage};
use fraktor_edge_kernel_domain::{offline::EdgeOfflinePolicy, EdgeProfile};
use fraktor_edge_port::frame::EdgeFrameKind;
use tokio::{
  net::{TcpListener, TcpStream},
  runtime::Handle,
  sync::mpsc::UnboundedReceiver,
  time::sleep,
};
use tokio_rustls::client::TlsStream;
use tokio_tungstenite::tungstenite::Message;

use crate::{
  fixtures::{
    connect_tls, lookup_device, silent_setup, DeadLetterCollector, MessageCollector, StreamDevice, TlsFixture,
  },
  test_time::{dilated, within_deadline},
  websocket_device::WebSocketDevice,
};

const PROFILE: EdgeProfile = EdgeProfile::constrained();

type Inbound = UnboundedReceiver<(ActorRef, EdgeMessage)>;

fn message(target: u32, payload: &[u8]) -> EdgeMessage {
  EdgeMessage::new(EdgeActorId::new(target), payload.to_vec())
}

fn ask_timeout() -> Timeout {
  Timeout::new(dilated(Duration::from_secs(5)))
}

async fn bind() -> (TcpListener, SocketAddr) {
  let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
  let address = listener.local_addr().expect("address");
  (listener, address)
}

async fn received(inbound: &mut Inbound) -> (ActorRef, EdgeMessage) {
  within_deadline("a message from a device", inbound.recv()).await.expect("the receiver runs")
}

async fn connect_wss(address: SocketAddr, tls: &TlsFixture, name: &str) -> WebSocketDevice<TlsStream<TcpStream>> {
  WebSocketDevice::upgrade(connect_tls(address, Arc::clone(&tls.client_config), name).await.stream).await
}

async fn start_websocket_gateway(name: &str) -> (SpawnedActorSystem, ActorRef, Inbound, SocketAddr) {
  let (listener, address) = bind().await;
  let runtime = Handle::current();
  let (system, (gateway, inbound)) = spawn_system(&runtime.clone(), name, silent_setup(), |system| {
    let (receiver, inbound) = MessageCollector::spawn(system);
    let gateway = TokioEdgeGateway::new(listener, runtime, PROFILE, EdgeOfflinePolicy::DropNewest, receiver);
    (system.actor_of(gateway.with_websocket().into_props()), inbound)
  });
  (system, gateway, inbound, address)
}

#[tokio::test]
async fn a_websocket_gateway_ignores_message_borders_and_answers_pings() {
  let (system, gateway, mut inbound, address) = start_websocket_gateway("ws-single").await;
  let mut device = WebSocketDevice::connect(address).await;
  device.greet(8).await;

  let both = [device.encode_message(1, b"first"), device.encode_message(2, b"second")].concat();
  let (head, tail) = both.split_at(3);
  device.send(Message::binary(head.to_vec())).await;
  device.send(Message::binary(Vec::new())).await;
  device.send(Message::binary(tail.to_vec())).await;
  assert_eq!(received(&mut inbound).await, (gateway.clone(), message(1, b"first")));
  assert_eq!(received(&mut inbound).await, (gateway.clone(), message(2, b"second")));

  // The gateway grants credit back once it has delivered the messages. Those frames may come first.
  device.send(Message::Ping(b"alive".to_vec().into())).await;
  loop {
    match device.next().await.expect("the gateway keeps the connection").expect("a message") {
      | Message::Pong(payload) => break assert_eq!(&payload[..], b"alive"),
      | other => assert!(other.is_binary(), "neither a frame nor the pong: {other:?}"),
    }
  }

  let ask = gateway.ask_with_timeout(message(42, b"question"), ask_timeout());
  assert_eq!(device.next_data_message().await, message(42, b"question"));
  device.send_message(42, b"answer").await;
  let answer = within_deadline("the answer", ask).await.expect("an answer");
  assert_eq!(answer.downcast_ref::<EdgeMessage>(), Some(&message(42, b"answer")));

  device.close().await;
  assert!(within_deadline("shutdown", system.shutdown()).await.is_ok());
}

#[tokio::test]
async fn a_websocket_gateway_resets_devices_that_send_anything_but_binary_frames() {
  let (system, gateway, mut inbound, address) = start_websocket_gateway("ws-reject").await;

  let tcp = within_deadline("tcp connect", TcpStream::connect(address)).await.expect("tcp connect");
  let mut raw = StreamDevice::new(tcp);
  raw.send_frame(EdgeFrameKind::Handshake, &[0, 8, 0, 8]).await;
  // The gateway takes the frame for the start of a request, so it waits for more until the device ends.
  raw.shutdown().await;
  assert_eq!(raw.next_frame().await, None, "raw frames are no upgrade request");

  let mut text = WebSocketDevice::connect(address).await;
  text.send(Message::text("hello")).await;
  assert_eq!(text.next_frame().await, None, "a text message is no greeting");

  let mut greeted = WebSocketDevice::connect(address).await;
  greeted.greet(8).await;
  greeted.send(Message::text("hello")).await;
  assert_eq!(greeted.next_frame().await, None, "a text message ends the connection");

  let mut valid = WebSocketDevice::connect(address).await;
  valid.greet(8).await;
  valid.send_message(1, b"after-reject").await;
  assert_eq!(received(&mut inbound).await, (gateway, message(1, b"after-reject")));
  valid.close().await;
  assert!(within_deadline("shutdown", system.shutdown()).await.is_ok());
}

struct MixedHub {
  system: SpawnedActorSystem,
  hub: ActorRef,
  inbound: Inbound,
  dead_letters: UnboundedReceiver<EdgeMessage>,
  tls: TlsFixture,
  tcp: SocketAddr,
  tls_tcp: SocketAddr,
  ws: SocketAddr,
  wss: SocketAddr,
}

impl MixedHub {
  /// Starts one hub with a listener for each kind of transport. TLS devices are known by their server
  /// name, and the others by the listener that they reach.
  async fn start(name: &str) -> Self {
    let tls = TlsFixture::generate(&["tls-device", "wss-device"]);
    let ((tcp_listener, tcp), (tls_listener, tls_tcp)) = (bind().await, bind().await);
    let ((ws_listener, ws), (wss_listener, wss)) = (bind().await, bind().await);
    let runtime = Handle::current();
    let server_config = Arc::clone(&tls.server_config);
    let (system, (hub, inbound, dead_letters)) = spawn_system(&runtime.clone(), name, silent_setup(), |system| {
      let (receiver, inbound) = MessageCollector::spawn(system);
      let (_collector, dead_letters) = DeadLetterCollector::spawn(system);
      let hub = TokioEdgeHub::new(runtime, PROFILE, EdgeOfflinePolicy::DropNewest, receiver)
        .with_tcp_listener(tcp_listener)
        .with_tls_listener(tls_listener, Arc::clone(&server_config))
        .with_websocket_listener(ws_listener)
        .with_secure_websocket_listener(wss_listener, server_config)
        .with_authenticator(move |peer| {
          let plain = if peer.local_addr() == ws { "ws-device" } else { "w5500" };
          EdgeDeviceId::new(if peer.is_tls() { peer.server_name()? } else { plain })
        });
      (system.actor_of(hub.into_props()), inbound, dead_letters)
    });
    Self { system, hub, inbound, dead_letters, tls, tcp, tls_tcp, ws, wss }
  }

  async fn proxy(&self, device: &str) -> ActorRef {
    lookup_device(&self.hub, device).await.expect("the device is connected")
  }

  async fn w5500(&self) -> StreamDevice<TcpStream> {
    let tcp = within_deadline("tcp connect", TcpStream::connect(self.tcp)).await.expect("tcp connect");
    let mut device = StreamDevice::new(tcp);
    device.greet(8).await;
    device
  }

  /// Stops the hub, and waits until its proxies and listeners are gone too.
  async fn stop(self, proxies: Vec<ActorRef>) {
    self.hub.tell(PoisonPill, self.hub.no_sender());
    within_deadline("the hub and its proxies to stop", async {
      while !self.hub.is_terminated() || !proxies.iter().all(ActorRef::is_terminated) {
        sleep(dilated(Duration::from_millis(5))).await;
      }
      for address in [self.tcp, self.tls_tcp, self.ws, self.wss] {
        while TcpStream::connect(address).await.is_ok() {
          sleep(dilated(Duration::from_millis(5))).await;
        }
      }
    })
    .await;
    assert!(within_deadline("shutdown", self.system.shutdown()).await.is_ok());
    let weak: Vec<_> = proxies.iter().map(ActorRef::downgrade).collect();
    drop((self.hub, self.inbound, self.dead_letters, proxies));
    assert!(weak.iter().all(|proxy| proxy.upgrade().is_none()), "a cycle keeps a proxy alive");
  }
}

#[tokio::test]
async fn one_hub_serves_tcp_tls_ws_and_wss_devices_at_the_same_time() {
  let mut host = MixedHub::start("hub-mixed").await;
  let ((mut raw, mut tls), (mut ws, mut wss)) = tokio::join!(
    async {
      let mut tls = connect_tls(host.tls_tcp, Arc::clone(&host.tls.client_config), "tls-device").await;
      tokio::join!(host.w5500(), async {
        tls.greet(8).await;
        tls
      })
    },
    async {
      let (mut ws, mut wss) =
        tokio::join!(WebSocketDevice::connect(host.ws), connect_wss(host.wss, &host.tls, "wss-device"));
      tokio::join!(ws.greet(8), wss.greet(8));
      (ws, wss)
    }
  );
  let mut proxies = Vec::new();
  for device in ["w5500", "tls-device", "ws-device", "wss-device"] {
    let proxy = host.proxy(device).await;
    assert!(!proxies.contains(&proxy), "{device} has a proxy of its own");
    proxies.push(proxy);
  }

  tokio::join!(
    raw.send_message(1, b"from-raw"),
    tls.send_message(1, b"from-tls"),
    ws.send_message(1, b"from-ws"),
    wss.send_message(1, b"from-wss"),
  );
  let mut arrived = Vec::new();
  for _ in &proxies {
    arrived.push(received(&mut host.inbound).await);
  }
  for (proxy, payload) in proxies.iter().zip([&b"from-raw"[..], b"from-tls", b"from-ws", b"from-wss"]) {
    assert!(arrived.contains(&(proxy.clone(), message(1, payload))), "{payload:?} names its own proxy as sender");
  }
  // These hold the proxies, and the end of the test looks for anything else that does.
  drop(arrived);

  for (number, proxy) in (0_u8..).zip(&proxies) {
    proxy.tell(message(10, &[number]), proxy.no_sender());
  }
  // Every ask waits before the first device answers, and all of them name the same target.
  let asks: Vec<_> = (0_u8..)
    .zip(&proxies)
    .map(|(number, proxy)| proxy.ask_with_timeout(message(20, &[number]), ask_timeout()))
    .collect();
  let told =
    tokio::join!(raw.next_data_message(), tls.next_data_message(), ws.next_data_message(), wss.next_data_message());
  assert_eq!(told, (message(10, &[0]), message(10, &[1]), message(10, &[2]), message(10, &[3])));
  let asked =
    tokio::join!(raw.next_data_message(), tls.next_data_message(), ws.next_data_message(), wss.next_data_message());
  assert_eq!(asked, (message(20, &[0]), message(20, &[1]), message(20, &[2]), message(20, &[3])));
  wss.send_message(20, &[103]).await;
  ws.send_message(20, &[102]).await;
  tls.send_message(20, &[101]).await;
  raw.send_message(20, &[100]).await;
  for (number, ask) in (100_u8..).zip(asks) {
    let answer = within_deadline("the answer", ask).await.expect("an answer");
    assert_eq!(answer.downcast_ref::<EdgeMessage>(), Some(&message(20, &[number])));
  }
  host.stop(proxies).await;
}

#[tokio::test]
async fn a_wss_device_that_flaps_gets_its_queue_while_the_w5500_device_goes_on() {
  let mut host = MixedHub::start("hub-ws-flap").await;
  let mut raw = host.w5500().await;
  let mut first = connect_wss(host.wss, &host.tls, "wss-device").await;
  first.greet(8).await;
  let (raw_proxy, proxy) = (host.proxy("w5500").await, host.proxy("wss-device").await);

  first.close().await;
  let limit = u8::try_from(PROFILE.max_offline_queue()).expect("a short queue");
  for number in 1..limit {
    proxy.tell(message(5, &[number]), proxy.no_sender());
  }
  let ask = proxy.ask_with_timeout(message(55, b"offline"), ask_timeout());
  proxy.tell(message(5, b"overflow"), proxy.no_sender());
  let lost = within_deadline("a dead letter", host.dead_letters.recv()).await.expect("the listener runs");
  assert_eq!(lost, message(5, b"overflow"));

  raw_proxy.tell(message(6, b"meanwhile"), raw_proxy.no_sender());
  assert_eq!(raw.next_data_message().await, message(6, b"meanwhile"));

  let mut second = connect_wss(host.wss, &host.tls, "wss-device").await;
  second.greet(2).await;
  assert_eq!(host.proxy("wss-device").await, proxy, "the device keeps its proxy");
  assert_eq!(second.next_data_message().await, message(5, &[1]));
  assert_eq!(second.next_data_message().await, message(5, &[2]));
  // The device granted two messages, so the pong comes before the third.
  second.send(Message::Ping(Vec::new().into())).await;
  assert!(matches!(second.next().await, Some(Ok(Message::Pong(_)))), "a message without credit");

  // The device comes back without having closed its connection, and the gateway ends the old one.
  let mut third = connect_wss(host.wss, &host.tls, "wss-device").await;
  third.greet(8).await;
  assert!(matches!(second.next().await, Some(Ok(Message::Close(_)))), "the gateway says goodbye");
  for number in 3..limit {
    assert_eq!(third.next_data_message().await, message(5, &[number]));
  }
  assert_eq!(third.next_data_message().await, message(55, b"offline"));
  third.send_message(55, b"answer").await;
  let answer = within_deadline("the answer", ask).await.expect("an answer");
  assert_eq!(answer.downcast_ref::<EdgeMessage>(), Some(&message(55, b"answer")));
  host.stop(vec![raw_proxy, proxy]).await;
}
