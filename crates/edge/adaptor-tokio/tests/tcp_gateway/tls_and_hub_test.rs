// SPDX-License-Identifier: Apache-2.0

//! Real-path Tokio integration tests for `rustls` TLS termination and multi-device proxy actors.

use std::{io::ErrorKind, net::SocketAddr, sync::Arc, time::Duration};

use fraktor_actor::adaptor::spawn_system;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{configuration::LoggingSettings, ActorSystem},
    dead_letter::DeadLetter,
    logging::LogLevel,
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, PoisonPill, Props, Terminated,
  },
  event::EventClass,
  message::Message,
  timing::timeout::Timeout,
};
use fraktor_edge_adaptor_tokio::{
  hub::{EdgeDeviceEvent, EdgeDeviceId, EdgeDisconnectPolicy, LookupDevice, TokioEdgeHub},
  TokioEdgeGateway,
};
use fraktor_edge_domain::{offline::EdgeOfflinePolicy, EdgeProfile};
use fraktor_edge_kernel::{
  message::{EdgeActorId, EdgeMessage},
  wire::{EdgeFrameDecoder, EdgeWireCodec},
};
use fraktor_edge_port::{
  frame::{EdgeFrame, EdgeFrameKind},
  EdgeCodecPort,
};
use rcgen::generate_simple_self_signed;
use rustls::{
  crypto::ring,
  pki_types::{CertificateDer, PrivateKeyDer, ServerName},
  ClientConfig, RootCertStore, ServerConfig,
};
use tokio::{
  io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
  net::{TcpListener, TcpStream},
  runtime::Handle,
  sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender},
  time::sleep,
};
use tokio_rustls::{client::TlsStream, TlsConnector};

use crate::test_time::{dilated, within_deadline};

const PROFILE: EdgeProfile = EdgeProfile::constrained();

struct TlsFixture {
  server_config: Arc<ServerConfig>,
  client_config: Arc<ClientConfig>,
}

impl TlsFixture {
  fn generate(subject_alt_names: &[&str]) -> Self {
    let names: Vec<String> = subject_alt_names.iter().map(|name| (*name).to_owned()).collect();
    let certified = generate_simple_self_signed(names).expect("self-signed certificate");
    let cert_der: CertificateDer<'static> = certified.cert.der().clone();
    let key_der = PrivateKeyDer::Pkcs8(certified.key_pair.serialize_der().into());

    #[expect(deprecated, reason = "ring crypto provider avoids CMake/aws-lc-sys builds in test fixtures")]
    let provider = Arc::new(ring::default_provider());
    let server_config = ServerConfig::builder_with_provider(Arc::clone(&provider))
      .with_safe_default_protocol_versions()
      .expect("server protocol versions")
      .with_no_client_auth()
      .with_single_cert(vec![cert_der.clone()], key_der)
      .expect("server cert");

    let mut roots = RootCertStore::empty();
    roots.add(cert_der).expect("add root cert");
    let client_config = ClientConfig::builder_with_provider(provider)
      .with_safe_default_protocol_versions()
      .expect("client protocol versions")
      .with_root_certificates(roots)
      .with_no_client_auth();

    Self { server_config: Arc::new(server_config), client_config: Arc::new(client_config) }
  }
}

struct StreamDevice<S> {
  stream: S,
  decoder: EdgeFrameDecoder,
  seq: u32,
}

impl<S: AsyncRead + AsyncWrite + Unpin> StreamDevice<S> {
  fn new(stream: S) -> Self {
    Self { stream, decoder: EdgeFrameDecoder::new(PROFILE), seq: 0 }
  }

  async fn greet(&mut self, credit: u8) {
    self.send_frame(EdgeFrameKind::Handshake, &[0, 8, 0, credit]).await;
    let ack = self.next_frame().await.expect("handshake acknowledgement");
    assert_eq!(ack.kind(), EdgeFrameKind::HandshakeAck);
  }

  async fn send_message(&mut self, target: u32, payload: &[u8]) {
    let mut bytes = Vec::with_capacity(4 + payload.len());
    bytes.extend_from_slice(&target.to_be_bytes());
    bytes.extend_from_slice(payload);
    self.send_frame(EdgeFrameKind::Data, &bytes).await;
  }

  async fn next_data_message(&mut self) -> EdgeMessage {
    loop {
      let frame = self.next_frame().await.expect("frame from gateway");
      if frame.kind() == EdgeFrameKind::Data {
        let (target, payload) = frame.payload().split_first_chunk::<4>().expect("valid edge message payload");
        return EdgeMessage::new(EdgeActorId::new(u32::from_be_bytes(*target)), payload.to_vec());
      }
    }
  }

  async fn send_frame(&mut self, kind: EdgeFrameKind, payload: &[u8]) {
    self.seq += 1;
    let frame = EdgeFrame::new(self.seq, kind, payload.to_vec());
    let mut encoded = Vec::new();
    EdgeWireCodec::new(PROFILE).encode(&frame, &mut encoded).expect("encode");
    within_deadline("write frame", self.stream.write_all(&encoded)).await.expect("write");
    within_deadline("flush frame", self.stream.flush()).await.expect("flush");
  }

  async fn next_frame(&mut self) -> Option<EdgeFrame> {
    loop {
      if let Some(frame) = self.decoder.next_frame().expect("valid frame from gateway") {
        return Some(frame);
      }
      let mut buf = [0_u8; 1024];
      match within_deadline("read frame", self.stream.read(&mut buf)).await {
        | Ok(0) => return None,
        | Ok(count) => self.decoder.push(&buf[..count]),
        | Err(error) if matches!(error.kind(), ErrorKind::ConnectionReset | ErrorKind::UnexpectedEof) => return None,
        | Err(error) => panic!("unexpected read error: {error}"),
      }
    }
  }

  async fn shutdown(&mut self) {
    within_deadline("shutdown stream", self.stream.shutdown()).await.expect("shutdown");
  }
}

struct MessageCollector(UnboundedSender<(ActorRef, EdgeMessage)>);

impl MessageCollector {
  fn spawn(system: &mut ActorSystem) -> (ActorRef, UnboundedReceiver<(ActorRef, EdgeMessage)>) {
    let (tx, rx) = unbounded_channel();
    (system.actor_of(Props::new(move || Self(tx.clone()))), rx)
  }
}

impl Actor for MessageCollector {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(edge_message) = message.downcast_ref::<EdgeMessage>() {
      self.0.send((context.sender(), edge_message.clone())).expect("receiver open");
    }
    Ok(())
  }
}

struct DeadLetterCollector(UnboundedSender<EdgeMessage>);

impl DeadLetterCollector {
  fn spawn(system: &mut ActorSystem) -> (ActorRef, UnboundedReceiver<EdgeMessage>) {
    let (tx, rx) = unbounded_channel();
    let actor = system.actor_of(Props::new(move || Self(tx.clone())));
    system.event_stream().subscribe(Some(actor.clone()), EventClass::of::<DeadLetter>());
    (actor, rx)
  }
}

impl Actor for DeadLetterCollector {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(letter) = message.downcast_ref::<DeadLetter>() {
      if let Some(edge_message) = letter.message().downcast_ref::<EdgeMessage>() {
        self.0.send(edge_message.clone()).expect("dead letter channel open");
      }
    }
    Ok(())
  }
}

struct EventCollector(UnboundedSender<EdgeDeviceEvent>);

impl EventCollector {
  fn spawn(system: &mut ActorSystem) -> (ActorRef, UnboundedReceiver<EdgeDeviceEvent>) {
    let (tx, rx) = unbounded_channel();
    (system.actor_of(Props::new(move || Self(tx.clone()))), rx)
  }
}

impl Actor for EventCollector {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(event) = message.downcast_ref::<EdgeDeviceEvent>() {
      self.0.send(event.clone()).expect("event channel open");
    }
    Ok(())
  }
}

struct WatchCollector(UnboundedSender<ActorRef>);

impl WatchCollector {
  fn spawn(system: &mut ActorSystem) -> (ActorRef, UnboundedReceiver<ActorRef>) {
    let (tx, rx) = unbounded_channel();
    (system.actor_of(Props::new(move || Self(tx.clone()))), rx)
  }
}

impl Actor for WatchCollector {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(target) = message.downcast_ref::<ActorRef>() {
      context.watch(target);
    } else if let Some(terminated) = message.downcast_ref::<Terminated>() {
      self.0.send(terminated.target().clone()).expect("watch channel open");
    }
    Ok(())
  }
}

fn silent_setup() -> ActorSystemSetup {
  ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off))
}

async fn connect_tls(
  addr: SocketAddr,
  client_config: Arc<ClientConfig>,
  sni: &str,
) -> StreamDevice<TlsStream<TcpStream>> {
  let tcp = within_deadline("tcp connect", TcpStream::connect(addr)).await.expect("tcp connect");
  let connector = TlsConnector::from(client_config);
  let server_name = ServerName::try_from(sni.to_owned()).expect("valid SNI");
  let tls = within_deadline("tls handshake", connector.connect(server_name, tcp)).await.expect("tls connect");
  StreamDevice::new(tls)
}

async fn lookup_device(hub: &ActorRef, id: &str) -> Option<ActorRef> {
  let timeout = Timeout::new(dilated(Duration::from_secs(5)));
  let reply = within_deadline(
    "lookup device",
    hub.ask_with_timeout(LookupDevice::new(EdgeDeviceId::new(id).expect("non-empty")), timeout),
  )
  .await
  .expect("lookup ask succeeded");
  reply.downcast_ref::<Option<ActorRef>>().expect("Option<ActorRef> reply").clone()
}

#[tokio::test]
async fn tls_gateway_handshakes_and_exchanges_tell_and_ask_bidirectionally() {
  let tls = TlsFixture::generate(&["localhost"]);
  let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
  let addr = listener.local_addr().expect("addr");
  let runtime = Handle::current();
  let server_config = Arc::clone(&tls.server_config);

  let (system, (gateway, mut inbound)) = spawn_system(&runtime.clone(), "tls-single", silent_setup(), |system| {
    let (receiver, inbound) = MessageCollector::spawn(system);
    let props = TokioEdgeGateway::new(listener, runtime, PROFILE, EdgeOfflinePolicy::DropNewest, receiver)
      .with_tls(server_config)
      .into_props();
    (system.actor_of(props), inbound)
  });

  let mut device = connect_tls(addr, Arc::clone(&tls.client_config), "localhost").await;
  device.greet(8).await;

  device.send_message(7, b"hello-tls").await;
  let (sender, received) = within_deadline("inbound over TLS", inbound.recv()).await.expect("message");
  assert_eq!(sender, gateway);
  assert_eq!(received, EdgeMessage::new(EdgeActorId::new(7), b"hello-tls".to_vec()));

  gateway.tell(EdgeMessage::new(EdgeActorId::new(9), b"tell-tls".to_vec()), gateway.no_sender());
  assert_eq!(device.next_data_message().await, EdgeMessage::new(EdgeActorId::new(9), b"tell-tls".to_vec()));

  let ask_timeout = Timeout::new(dilated(Duration::from_secs(5)));
  let ask_future = gateway.ask_with_timeout(EdgeMessage::new(EdgeActorId::new(42), b"req".to_vec()), ask_timeout);
  assert_eq!(device.next_data_message().await, EdgeMessage::new(EdgeActorId::new(42), b"req".to_vec()));
  device.send_message(42, b"resp").await;

  let reply = within_deadline("ask reply over TLS", ask_future).await.expect("ask succeeded");
  assert_eq!(reply.downcast_ref::<EdgeMessage>(), Some(&EdgeMessage::new(EdgeActorId::new(42), b"resp".to_vec())));

  device.shutdown().await;
  assert!(within_deadline("shutdown", system.shutdown()).await.is_ok());
}

#[tokio::test]
async fn tls_gateway_rejects_invalid_tls_handshake_and_continues_serving_valid_clients() {
  let tls = TlsFixture::generate(&["localhost"]);
  let untrusted = TlsFixture::generate(&["other.invalid"]);
  let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
  let addr = listener.local_addr().expect("addr");
  let runtime = Handle::current();
  let server_config = Arc::clone(&tls.server_config);

  let (system, (_gateway, mut inbound)) = spawn_system(&runtime.clone(), "tls-reject", silent_setup(), |system| {
    let (receiver, inbound) = MessageCollector::spawn(system);
    let props = TokioEdgeGateway::new(listener, runtime, PROFILE, EdgeOfflinePolicy::DropNewest, receiver)
      .with_tls(server_config)
      .into_props();
    (system.actor_of(props), inbound)
  });

  // Negative control 1: plaintext client speaking raw edge frames to a TLS listener is rejected.
  let mut plain = StreamDevice::new(within_deadline("plain connect", TcpStream::connect(addr)).await.expect("tcp"));
  plain.send_frame(EdgeFrameKind::Handshake, &[0, 8, 0, 8]).await;
  let mut response = Vec::new();
  match within_deadline("plain rejected eof", plain.stream.read_to_end(&mut response)).await {
    | Ok(_) => {
      // rustls may send a TLS Alert record (0x15) before closing; never a valid edge HandshakeAck.
      if !response.is_empty() {
        assert_eq!(response[0], 0x15, "expected TLS alert record or immediate close, got {response:?}");
      }
    },
    | Err(error) => assert_eq!(error.kind(), ErrorKind::ConnectionReset),
  }

  // Negative control 2: TLS client with an untrusted root fails the TLS handshake cleanly.
  let tcp = within_deadline("untrusted tcp", TcpStream::connect(addr)).await.expect("tcp");
  let bad_connector = TlsConnector::from(Arc::clone(&untrusted.client_config));
  let sni = ServerName::try_from("localhost".to_owned()).expect("sni");
  let bad_result = within_deadline("untrusted tls", bad_connector.connect(sni, tcp)).await;
  assert!(bad_result.is_err(), "untrusted server certificate must fail TLS verification");

  // A subsequent valid TLS client still connects and exchanges frames cleanly.
  let mut valid = connect_tls(addr, Arc::clone(&tls.client_config), "localhost").await;
  valid.greet(8).await;
  valid.send_message(1, b"after-reject").await;
  let (_sender, msg) = within_deadline("valid message", inbound.recv()).await.expect("msg");
  assert_eq!(msg, EdgeMessage::new(EdgeActorId::new(1), b"after-reject".to_vec()));

  valid.shutdown().await;
  assert!(within_deadline("shutdown", system.shutdown()).await.is_ok());
}

#[tokio::test]
async fn multi_device_hub_interoperates_raw_tcp_and_tls_clients_concurrently() {
  let tls = TlsFixture::generate(&["tls-alpha.edge.local", "tls-beta.edge.local", "untrusted.edge.local"]);
  let tcp_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind tcp");
  let tls_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind tls");
  let tcp_addr = tcp_listener.local_addr().expect("tcp addr");
  let tls_addr = tls_listener.local_addr().expect("tls addr");
  let runtime = Handle::current();
  let server_config = Arc::clone(&tls.server_config);

  let (system, (hub, mut inbound, mut events)) =
    spawn_system(&runtime.clone(), "hub-multi", silent_setup(), |system| {
      let (receiver, inbound) = MessageCollector::spawn(system);
      let (event_actor, events) = EventCollector::spawn(system);
      let props = TokioEdgeHub::new(runtime, PROFILE, EdgeOfflinePolicy::DropNewest, receiver)
        .with_tcp_listener(tcp_listener)
        .with_tls_listener(tls_listener, server_config)
        .with_event_listener(event_actor)
        .with_authenticator(|peer| {
          if peer.is_tls() {
            match peer.server_name()? {
              | "tls-alpha.edge.local" => EdgeDeviceId::new("tls-alpha"),
              | "tls-beta.edge.local" => EdgeDeviceId::new("tls-beta"),
              | _ => None,
            }
          } else {
            EdgeDeviceId::new("w5500-lan")
          }
        })
        .into_props();
      (system.actor_of(props), inbound, events)
    });

  // Unauthenticated TLS device is rejected before attaching a proxy actor.
  let mut rejected = connect_tls(tls_addr, Arc::clone(&tls.client_config), "untrusted.edge.local").await;
  rejected.send_frame(EdgeFrameKind::Handshake, &[0, 8, 0, 8]).await;
  assert_eq!(rejected.next_frame().await, None, "rejected device receives no HandshakeAck");
  assert_eq!(lookup_device(&hub, "untrusted.edge.local").await, None);

  // Connect raw TCP (simulated W5500) and two TLS edge devices concurrently.
  let mut raw_dev = StreamDevice::new(within_deadline("raw tcp", TcpStream::connect(tcp_addr)).await.expect("tcp"));
  raw_dev.greet(8).await;
  let mut tls_a = connect_tls(tls_addr, Arc::clone(&tls.client_config), "tls-alpha.edge.local").await;
  tls_a.greet(8).await;
  let mut tls_b = connect_tls(tls_addr, Arc::clone(&tls.client_config), "tls-beta.edge.local").await;
  tls_b.greet(8).await;

  // Drain the three Connected lifecycle events and verify lookup returns distinct proxy ActorRefs.
  for _ in 0..3 {
    let event = within_deadline("connected event", events.recv()).await.expect("event");
    assert!(matches!(event, EdgeDeviceEvent::Connected { .. }));
  }
  let raw_proxy = lookup_device(&hub, "w5500-lan").await.expect("raw proxy");
  let alpha_proxy = lookup_device(&hub, "tls-alpha").await.expect("alpha proxy");
  let beta_proxy = lookup_device(&hub, "tls-beta").await.expect("beta proxy");
  assert_ne!(raw_proxy, alpha_proxy);
  assert_ne!(alpha_proxy, beta_proxy);
  assert_ne!(raw_proxy, beta_proxy);

  // Bidirectional inbound messages carry each device's own proxy ActorRef as sender.
  raw_dev.send_message(1, b"from-w5500").await;
  tls_a.send_message(2, b"from-alpha").await;
  tls_b.send_message(3, b"from-beta").await;

  let mut received_from = Vec::new();
  for _ in 0..3 {
    received_from.push(within_deadline("inbound msg", inbound.recv()).await.expect("inbound"));
  }
  assert!(received_from.contains(&(raw_proxy.clone(), EdgeMessage::new(EdgeActorId::new(1), b"from-w5500".to_vec()))));
  assert!(received_from.contains(&(alpha_proxy.clone(), EdgeMessage::new(EdgeActorId::new(2), b"from-alpha".to_vec()))));
  assert!(received_from.contains(&(beta_proxy.clone(), EdgeMessage::new(EdgeActorId::new(3), b"from-beta".to_vec()))));

  // Outbound tell and ask through each device's respective proxy ActorRef without cross-talk.
  raw_proxy.tell(EdgeMessage::new(EdgeActorId::new(10), b"to-w5500".to_vec()), raw_proxy.no_sender());
  assert_eq!(raw_dev.next_data_message().await, EdgeMessage::new(EdgeActorId::new(10), b"to-w5500".to_vec()));

  let ask_timeout = Timeout::new(dilated(Duration::from_secs(5)));
  let ask_a = alpha_proxy.ask_with_timeout(EdgeMessage::new(EdgeActorId::new(20), b"q-a".to_vec()), ask_timeout);
  let ask_b = beta_proxy.ask_with_timeout(EdgeMessage::new(EdgeActorId::new(30), b"q-b".to_vec()), ask_timeout);
  assert_eq!(tls_a.next_data_message().await, EdgeMessage::new(EdgeActorId::new(20), b"q-a".to_vec()));
  assert_eq!(tls_b.next_data_message().await, EdgeMessage::new(EdgeActorId::new(30), b"q-b".to_vec()));
  tls_a.send_message(20, b"a-a").await;
  tls_b.send_message(30, b"a-b").await;

  let reply_a = within_deadline("ask alpha", ask_a).await.expect("alpha reply");
  let reply_b = within_deadline("ask beta", ask_b).await.expect("beta reply");
  assert_eq!(reply_a.downcast_ref::<EdgeMessage>(), Some(&EdgeMessage::new(EdgeActorId::new(20), b"a-a".to_vec())));
  assert_eq!(reply_b.downcast_ref::<EdgeMessage>(), Some(&EdgeMessage::new(EdgeActorId::new(30), b"a-b".to_vec())));

  raw_dev.shutdown().await;
  tls_a.shutdown().await;
  tls_b.shutdown().await;
  assert!(within_deadline("shutdown", system.shutdown()).await.is_ok());
}

#[tokio::test]
async fn multi_device_hub_buffers_offline_and_recovers_on_flap_and_reconnect() {
  let tls = TlsFixture::generate(&["flap.edge.local"]);
  let tls_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
  let tls_addr = tls_listener.local_addr().expect("addr");
  let runtime = Handle::current();
  let server_config = Arc::clone(&tls.server_config);

  let (system, (hub, mut dead_letters)) = spawn_system(&runtime.clone(), "hub-flap", silent_setup(), |system| {
    let (receiver, _inbound) = MessageCollector::spawn(system);
    let (_dl_actor, dead_letters) = DeadLetterCollector::spawn(system);
    let props = TokioEdgeHub::new(runtime, PROFILE, EdgeOfflinePolicy::DropNewest, receiver)
      .with_tls_listener(tls_listener, server_config)
      .with_disconnect_policy(EdgeDisconnectPolicy::KeepProxy)
      .with_authenticator(|peer| peer.server_name().and_then(EdgeDeviceId::new))
      .into_props();
    (system.actor_of(props), dead_letters)
  });

  let mut first = connect_tls(tls_addr, Arc::clone(&tls.client_config), "flap.edge.local").await;
  first.greet(8).await;
  let proxy = lookup_device(&hub, "flap.edge.local").await.expect("proxy");

  // Disconnect cleanly and wait for the gateway to observe EOF.
  first.shutdown().await;
  assert_eq!(first.next_frame().await, None);

  // Fill the bounded offline queue (max_offline_queue = 8 for constrained profile):
  // 7 regular tells + 1 offline ask = 8 queued, then 1 overflow tell -> dead letter.
  for seq in 0_u8..7 {
    proxy.tell(EdgeMessage::new(EdgeActorId::new(5), vec![seq]), proxy.no_sender());
  }
  let ask_timeout = Timeout::new(dilated(Duration::from_secs(5)));
  let offline_ask = proxy.ask_with_timeout(EdgeMessage::new(EdgeActorId::new(55), b"offline-q".to_vec()), ask_timeout);
  let overflow = EdgeMessage::new(EdgeActorId::new(5), b"overflow".to_vec());
  proxy.tell(overflow.clone(), proxy.no_sender());
  assert_eq!(within_deadline("overflow dead letter", dead_letters.recv()).await.expect("dl"), overflow);

  // Reconnect the same device: hub reuses the same proxy ActorRef and flushes all 8 buffered messages.
  let mut reconnected = connect_tls(tls_addr, Arc::clone(&tls.client_config), "flap.edge.local").await;
  reconnected.greet(8).await;
  assert_eq!(lookup_device(&hub, "flap.edge.local").await.as_ref(), Some(&proxy));

  for seq in 0_u8..7 {
    assert_eq!(reconnected.next_data_message().await, EdgeMessage::new(EdgeActorId::new(5), vec![seq]));
  }
  assert_eq!(reconnected.next_data_message().await, EdgeMessage::new(EdgeActorId::new(55), b"offline-q".to_vec()));
  reconnected.send_message(55, b"reconnected-a").await;
  let ask_reply = within_deadline("offline ask reply", offline_ask).await.expect("ask reply");
  assert_eq!(
    ask_reply.downcast_ref::<EdgeMessage>(),
    Some(&EdgeMessage::new(EdgeActorId::new(55), b"reconnected-a".to_vec()))
  );

  reconnected.shutdown().await;
  assert!(within_deadline("shutdown", system.shutdown()).await.is_ok());
}

#[tokio::test]
async fn multi_device_hub_stop_proxy_policy_notifies_death_watch_and_dead_letters_unsent() {
  let tls = TlsFixture::generate(&["ephemeral.edge.local"]);
  let tls_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
  let tls_addr = tls_listener.local_addr().expect("addr");
  let runtime = Handle::current();
  let server_config = Arc::clone(&tls.server_config);

  let (system, (hub, mut dead_letters, mut events, watcher, mut watched)) =
    spawn_system(&runtime.clone(), "hub-stop-proxy", silent_setup(), |system| {
      let (receiver, _inbound) = MessageCollector::spawn(system);
      let (_dl_actor, dead_letters) = DeadLetterCollector::spawn(system);
      let (event_actor, events) = EventCollector::spawn(system);
      let (watcher, watched) = WatchCollector::spawn(system);
      let props = TokioEdgeHub::new(runtime, PROFILE, EdgeOfflinePolicy::DropNewest, receiver)
        .with_tls_listener(tls_listener, server_config)
        .with_disconnect_policy(EdgeDisconnectPolicy::StopProxy)
        .with_event_listener(event_actor)
        .with_authenticator(|peer| peer.server_name().and_then(EdgeDeviceId::new))
        .into_props();
      (system.actor_of(props), dead_letters, events, watcher, watched)
    });

  let mut device = connect_tls(tls_addr, Arc::clone(&tls.client_config), "ephemeral.edge.local").await;
  // Grant 0 credits so an outbound message stays queued in the proxy until stop.
  device.greet(0).await;
  let connected = within_deadline("connected", events.recv()).await.expect("event");
  let proxy = match connected {
    | EdgeDeviceEvent::Connected { device_id, proxy } => {
      assert_eq!(device_id.as_str(), "ephemeral.edge.local");
      proxy
    },
    | EdgeDeviceEvent::Disconnected { .. } => panic!("expected Connected"),
  };

  watcher.tell(proxy.clone(), watcher.no_sender());
  let unsent = EdgeMessage::new(EdgeActorId::new(8), b"unsent-before-stop".to_vec());
  proxy.tell(unsent.clone(), proxy.no_sender());

  // Device disconnects: StopProxy stops the proxy, triggers DeathWatch Terminated, and dead-letters unsent.
  device.shutdown().await;
  assert_eq!(within_deadline("death watch Terminated", watched.recv()).await.expect("terminated"), proxy);
  assert_eq!(within_deadline("unsent dead letter", dead_letters.recv()).await.expect("dl"), unsent);
  let disconnected = within_deadline("disconnected event", events.recv()).await.expect("event");
  assert!(matches!(disconnected, EdgeDeviceEvent::Disconnected { proxy: ref p, .. } if *p == proxy));
  assert_eq!(lookup_device(&hub, "ephemeral.edge.local").await, None);

  // Reconnecting spawns a brand-new proxy ActorRef cleanly.
  let mut second = connect_tls(tls_addr, Arc::clone(&tls.client_config), "ephemeral.edge.local").await;
  second.greet(8).await;
  let new_proxy = lookup_device(&hub, "ephemeral.edge.local").await.expect("new proxy");
  assert_ne!(new_proxy, proxy);

  // Stopping the hub actor closes listeners and terminates all child proxy actors without leaks.
  hub.tell(PoisonPill, hub.no_sender());
  within_deadline("hub and child proxy terminate", async {
    while !hub.is_terminated() || !new_proxy.is_terminated() {
      sleep(dilated(Duration::from_millis(5))).await;
    }
  })
  .await;
  within_deadline("listener closes after hub stop", async {
    while TcpStream::connect(tls_addr).await.is_ok() {
      sleep(dilated(Duration::from_millis(5))).await;
    }
  })
  .await;

  assert!(within_deadline("shutdown", system.shutdown()).await.is_ok());
}
