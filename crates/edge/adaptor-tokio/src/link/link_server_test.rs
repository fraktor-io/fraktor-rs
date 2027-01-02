// SPDX-License-Identifier: Apache-2.0

use std::{
  io::{self, ErrorKind, Read},
  net::SocketAddr,
  sync::Arc,
};

// Links the execution host that the actor kernel needs.
use fraktor_actor as _;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_edge_domain::{accept::EdgeAcceptFailure, offline::EdgeOfflinePolicy, EdgeProfile};
use fraktor_edge_kernel::{wire::EdgeWireCodec, EdgeGatewaySession};
use fraktor_edge_port::{
  frame::{EdgeFrame, EdgeFrameKind},
  EdgeCodecPort, EdgeLinkError, EdgeLinkPort,
};
use futures_util::{SinkExt, StreamExt};
use rcgen::generate_simple_self_signed;
use rustls::{
  crypto::ring,
  pki_types::{PrivateKeyDer, ServerName},
  ClientConfig, RootCertStore, ServerConfig,
};
use tokio::{
  io::{AsyncReadExt, AsyncWriteExt, BufWriter},
  net::{TcpListener, TcpSocket, TcpStream},
  select,
  sync::Semaphore,
  task::{yield_now, JoinHandle},
  time::{advance, pause, resume, timeout, Instant},
};
use tokio_rustls::{TlsAcceptor, TlsConnector};
use tokio_tungstenite::{client_async, tungstenite::Message, WebSocketStream};

use super::{
  super::{probe_test::Probe, EdgeListener, ListenerLease},
  accept_failure, attach_and_serve, connect_timeout, greet, send, AcceptMode, Greeted, LinkEvent, LinkServer,
  OutboundQueue, TokioEdgeLink, CHUNK_FRAMES, READ_BYTES,
};

/// Size of the socket buffers. The system may round it up.
const BUFFER_BYTES: u32 = 1 << 16;
const PROFILE: EdgeProfile = EdgeProfile::constrained();
/// Profile whose send queue holds a MiB.
const LARGE: EdgeProfile = EdgeProfile::standard();
/// Header of a frame above the size limit, which ends the connection.
const OVERSIZED: [u8; 7] = [4, 0, 0, 0, 0, 0xff, 0xff];

fn handshake() -> EdgeFrame {
  EdgeFrame::new(1, EdgeFrameKind::Handshake, vec![0, 8, 0, 8])
}

fn encoded(frame: &EdgeFrame) -> Vec<u8> {
  let mut bytes = Vec::new();
  EdgeWireCodec::new(LARGE).encode(frame, &mut bytes).expect("a frame within the limits");
  bytes
}

/// Listens on a free port. What it accepts buffers much less than a full send queue of [`LARGE`].
fn listen() -> TcpListener {
  let listener = TcpSocket::new_v4().expect("socket");
  listener.set_send_buffer_size(BUFFER_BYTES).expect("buffer size");
  listener.bind(SocketAddr::from(([127, 0, 0, 1], 0))).expect("bind");
  listener.listen(1).expect("listen")
}

fn lent(listener: TcpListener) -> ListenerLease {
  EdgeListener::new(listener).lend().expect("an open listener")
}

/// Connects a device that buffers as little.
async fn connect(listener: &TcpListener) -> TcpStream {
  let device = TcpSocket::new_v4().expect("socket");
  device.set_recv_buffer_size(BUFFER_BYTES).expect("buffer size");
  device.connect(listener.local_addr().expect("address")).await.expect("connect")
}

/// Returns the two ends of a connection whose buffers hold much less than a full send queue of
/// [`LARGE`].
async fn connected() -> (TcpStream, TcpStream) {
  let listener = listen();
  let device = connect(&listener).await;
  let (gateway, _) = listener.accept().await.expect("accept");
  (device, gateway)
}

async fn greet_raw(stream: TcpStream, profile: EdgeProfile, offer: Arc<Semaphore>) -> io::Result<Greeted> {
  greet(stream, AcceptMode::default(), profile, offer, None).await
}

/// Serves `gateway` once it has greeted, and returns the task and the offered link.
async fn served(gateway: TcpStream, profile: EdgeProfile, probe: &mut Probe) -> (JoinHandle<()>, TokioEdgeLink) {
  let greeted = greet_raw(gateway, profile, Arc::new(Semaphore::new(1))).await.expect("a greeting");
  let connection = tokio::spawn(greeted.serve(profile, Arc::new(probe.waker()), probe.system_end()));
  (connection, opened(probe).await)
}

/// Waits for the next link that is offered.
async fn opened(probe: &mut Probe) -> TokioEdgeLink {
  loop {
    match probe.next().await {
      | Some(LinkEvent::Opened(link, _offer)) => return link,
      // An earlier connection has woken the actor.
      | Some(LinkEvent::Ready) => {},
      | None => panic!("no call asks for the events so far"),
    }
  }
}

/// Windows names a connection that its device gave up `ConnectionReset`, and the other systems `ConnectionAborted`.
#[test]
fn only_a_connection_that_its_device_gave_up_is_no_failure_of_the_listener() {
  for kind in [ErrorKind::ConnectionAborted, ErrorKind::ConnectionReset] {
    assert_eq!(accept_failure(&kind.into()), EdgeAcceptFailure::ConnectionAborted, "{kind:?}");
  }
  for kind in [ErrorKind::InvalidInput, ErrorKind::OutOfMemory, ErrorKind::PermissionDenied, ErrorKind::Other] {
    assert_eq!(accept_failure(&kind.into()), EdgeAcceptFailure::Listener, "{kind:?}");
  }
}

#[tokio::test]
async fn the_actor_is_woken_once_the_send_queue_has_been_written() {
  let mut probe = Probe::start("written-queue");
  let (mut device, mut gateway) = connected().await;
  let (_read, mut write) = gateway.split();
  let (queue, queued) = OutboundQueue::new(PROFILE);
  let message = EdgeFrame::new(1, EdgeFrameKind::Data, vec![0, 0, 0, 1, 7]);
  for _ in 0..PROFILE.initial_credits() {
    assert_eq!(queue.push(message.clone()), Ok(()));
  }
  assert_eq!(queue.push(message.clone()), Err(EdgeLinkError::Backpressure), "every slot is taken");
  drop(queue);

  send(queued, &mut write, EdgeWireCodec::new(PROFILE), &probe.waker()).await.expect("write");
  assert!(matches!(probe.events_so_far().await[..], [LinkEvent::Ready]));
  drop(gateway);
  let mut bytes = Vec::new();
  device.read_to_end(&mut bytes).await.expect("read");
  assert_eq!(bytes, encoded(&message).repeat(PROFILE.initial_credits().into()));
  probe.stop().await;
}

/// TLS and WebSocket may keep bytes back like this writer, and no later frame has to push them out.
#[tokio::test]
async fn no_layer_keeps_a_frame_back_once_the_actor_is_woken() {
  let mut probe = Probe::start("flushed-frame");
  let mut write = BufWriter::new(Vec::new());
  let (queue, queued) = OutboundQueue::new(PROFILE);
  assert_eq!(queue.push(handshake()), Ok(()));
  let waker = probe.waker();
  select! {
    ended = send(queued, &mut write, EdgeWireCodec::new(PROFILE), &waker) => panic!("the queue is open: {ended:?}"),
    event = probe.next() => assert!(matches!(event, Some(LinkEvent::Ready))),
  }
  assert_eq!(*write.get_ref(), encoded(&handshake()));
  probe.stop().await;
}

#[tokio::test]
async fn the_actor_is_woken_when_a_connection_ends_and_takes_what_had_arrived() {
  let mut probe = Probe::start("ended-connection");
  let (mut device, gateway) = connected().await;
  device.write_all(&[encoded(&handshake()), OVERSIZED.to_vec()].concat()).await.expect("write");
  let (connection, mut link) = served(gateway, PROFILE, &mut probe).await;

  connection.await.expect("the connection ends");
  assert!(matches!(probe.events_so_far().await[..], [LinkEvent::Ready]));
  link.start_turn();
  assert_eq!(link.try_recv_frame(), Ok(Some(handshake())));
  assert_eq!(link.try_recv_frame(), Err(EdgeLinkError::Closed));
  probe.stop().await;
}

/// Fills the send queue of a device that does not read, and returns the bytes that it holds.
fn fill(link: &mut TokioEdgeLink) -> Vec<u8> {
  let message = EdgeFrame::new(1, EdgeFrameKind::Data, vec![7; LARGE.max_frame_bytes().into()]);
  for number in 0..LARGE.initial_credits() {
    assert_eq!(link.send_frame(&message), Ok(()), "message {number}");
  }
  encoded(&message).repeat(LARGE.initial_credits().into())
}

/// Waits until `link` reports its end.
async fn ended(link: &mut TokioEdgeLink) {
  loop {
    link.start_turn();
    match link.try_recv_frame() {
      | Err(error) => break assert_eq!(error, EdgeLinkError::Closed),
      | Ok(_) => yield_now().await,
    }
  }
}

#[tokio::test]
async fn a_device_that_ends_its_sending_side_still_gets_the_frames_in_the_queue() {
  let mut probe = Probe::start("half-closed-connection");
  let (mut device, gateway) = connected().await;
  device.write_all(&encoded(&handshake())).await.expect("write");
  let (connection, mut link) = served(gateway, LARGE, &mut probe).await;
  let queued = fill(&mut link);

  device.shutdown().await.expect("end the sending side");
  assert!(matches!(probe.next().await, Some(LinkEvent::Ready)));
  let ping = EdgeFrame::new(2, EdgeFrameKind::Ping, Vec::new());
  assert_eq!(link.send_frame(&ping), Err(EdgeLinkError::Backpressure), "refused before the link reports its end");
  ended(&mut link).await;
  assert_eq!(link.send_frame(&ping), Err(EdgeLinkError::Backpressure), "refused after that");
  pause();
  advance(connect_timeout(LARGE) * 100).await;
  yield_now().await;
  resume();
  assert!(!connection.is_finished(), "the device may take its time");

  let mut bytes = Vec::new();
  device.read_to_end(&mut bytes).await.expect("read");
  assert!(bytes == queued, "{} of {} bytes arrived", bytes.len(), queued.len());
  connection.await.expect("the connection ends");
  drop(link);
  probe.stop().await;
}

#[tokio::test]
async fn a_new_connection_ends_the_last_writes_of_the_old_one() {
  let mut probe = Probe::start("last-writes");
  let (mut old, gateway) = connected().await;
  old.write_all(&encoded(&handshake())).await.expect("write");
  let (connection, mut link) = served(gateway, LARGE, &mut probe).await;
  fill(&mut link);
  link.start_turn();
  let mut session = EdgeGatewaySession::new(LARGE, EdgeOfflinePolicy::DropNewest);
  assert_eq!(session.open(link), []);
  old.shutdown().await.expect("end the sending side");
  while session.is_connected() {
    session.link_mut().expect("a link").start_turn();
    assert_eq!(session.exchange(), []);
    yield_now().await;
  }
  assert!(!connection.is_finished(), "frames still wait for the old connection");

  let (mut device, gateway) = connected().await;
  device.write_all(&encoded(&handshake())).await.expect("write");
  let (_connection, mut link) = served(gateway, LARGE, &mut probe).await;
  link.start_turn();
  assert_eq!(session.open(link), []);
  connection.await.expect("the old connection ends although its device does not read");
  assert!(session.is_connected());
  probe.stop().await;
}

/// The close notification does not fit the socket buffers, because the device does not read.
#[tokio::test]
async fn a_tls_connection_that_cannot_say_goodbye_is_reset_after_the_connect_timeout() {
  let mut probe = Probe::start("tls-goodbye");
  #[expect(deprecated, reason = "ring crypto provider avoids CMake/aws-lc-sys builds in test fixtures")]
  let provider = Arc::new(ring::default_provider());
  let identity = generate_simple_self_signed(["localhost".to_owned()]).expect("certificate");
  let certificate = identity.cert.der().clone();
  let key = PrivateKeyDer::try_from(identity.key_pair.serialize_der()).expect("key");
  let gateway_config = ServerConfig::builder_with_provider(Arc::clone(&provider))
    .with_safe_default_protocol_versions()
    .expect("versions")
    .with_no_client_auth()
    .with_single_cert(vec![certificate.clone()], key)
    .expect("gateway config");
  let mut roots = RootCertStore::empty();
  roots.add(certificate).expect("root");
  let device_config = ClientConfig::builder_with_provider(provider)
    .with_safe_default_protocol_versions()
    .expect("versions")
    .with_root_certificates(roots)
    .with_no_client_auth();
  let (device, gateway) = connected().await;
  let device = async {
    let name = ServerName::try_from("localhost").expect("name");
    let mut device = TlsConnector::from(Arc::new(device_config)).connect(name, device).await.expect("connect");
    device.write_all(&encoded(&handshake())).await.expect("write");
    device.flush().await.expect("flush");
    device
  };
  let acceptor = TlsAcceptor::from(Arc::new(gateway_config));
  let greeted = greet(gateway, AcceptMode::default().with_tls(acceptor), LARGE, Arc::new(Semaphore::new(1)), None);
  let (_device, greeted) = tokio::join!(device, greeted);
  let serving = greeted.expect("a greeting").serve(LARGE, Arc::new(probe.waker()), probe.system_end());
  let connection = tokio::spawn(serving);
  let mut link = opened(&mut probe).await;
  fill(&mut link);
  // The task runs only while this one waits. It writes until the buffers of the sockets are full.
  for _ in 0..1000 {
    yield_now().await;
  }
  link.close();
  yield_now().await;
  assert!(!connection.is_finished(), "the device has not read the queue");

  pause();
  timeout(connect_timeout(LARGE) * 2, connection).await.expect("the wait is bounded").expect("the connection ends");
  probe.stop().await;
}

/// Waits until the sockets have no room for more of the queue.
///
/// Linux acknowledges bytes late, and the acknowledgement frees room in the socket of the gateway. A pong
/// that nobody asked for carries it. Otherwise the close message would, and its answer would have room.
async fn fill_the_sockets(device: &mut WebSocketStream<TcpStream>, queued: usize) {
  let mut bytes = vec![0; queued];
  let mut arrived = 0;
  loop {
    device.send(Message::Pong(Vec::new().into())).await.expect("send");
    // The task runs only while this one waits. It writes until the buffers of the sockets are full.
    for _ in 0..1000 {
      yield_now().await;
    }
    let now = device.get_ref().peek(&mut bytes).await.expect("the first frames");
    if now == arrived {
      break assert!(arrived < queued, "the sockets have room for the whole queue");
    }
    arrived = now;
  }
}

/// Serves a WebSocket device whose send queue is full, and waits until the write of it is blocked. Returns
/// the device, the task, the link, and the bytes of the queue.
async fn blocked_websocket(probe: &mut Probe) -> (WebSocketStream<TcpStream>, JoinHandle<()>, TokioEdgeLink, Vec<u8>) {
  let (device, gateway) = connected().await;
  let device = async {
    let (mut device, _response) = client_async("ws://localhost/", device).await.expect("upgrade");
    device.send(Message::binary(encoded(&handshake()))).await.expect("send");
    device
  };
  let mode = AcceptMode::default().with_websocket();
  let greeted = greet(gateway, mode, LARGE, Arc::new(Semaphore::new(1)), None);
  let (mut device, greeted) = tokio::join!(device, greeted);
  let serving = greeted.expect("a greeting").serve(LARGE, Arc::new(probe.waker()), probe.system_end());
  let connection = tokio::spawn(serving);
  let mut link = opened(probe).await;
  let queued = fill(&mut link);
  fill_the_sockets(&mut device, queued.len()).await;
  assert_eq!(probe.events_so_far().await.len(), 0, "the queue has not been written");
  (device, connection, link, queued)
}

#[tokio::test]
async fn a_websocket_device_that_reads_late_gets_the_whole_queue_in_order() {
  let mut probe = Probe::start("late-websocket-reader");
  let (mut device, connection, mut link, queued) = blocked_websocket(&mut probe).await;
  let mut arrived = Vec::new();
  while arrived.len() < queued.len() {
    arrived.extend(device.next().await.expect("the connection goes on").expect("a message").into_data());
  }
  assert!(arrived == queued, "the frames arrive in order");
  link.close();
  connection.await.expect("the connection ends");
  probe.stop().await;
}

/// The actor keeps the link, as a session does until the next connection, so only the close message can
/// end the blocked write.
#[tokio::test]
async fn a_websocket_device_that_closes_without_reading_is_reset_after_the_connect_timeout() {
  let mut probe = Probe::start("closed-websocket");
  let (mut device, connection, mut link, _queued) = blocked_websocket(&mut probe).await;
  device.send(Message::Close(None)).await.expect("send");
  ended(&mut link).await;
  assert!(!connection.is_finished(), "the answer to the close message has no room");

  pause();
  timeout(connect_timeout(LARGE) * 2, connection).await.expect("the wait is bounded").expect("the connection ends");
  drop((device, link));
  probe.stop().await;
}

/// The end of the blocked write must leave the borders of the messages intact.
#[tokio::test]
async fn a_websocket_device_that_closes_and_then_reads_gets_an_answer_to_its_close_message() {
  let mut probe = Probe::start("answered-websocket");
  let (mut device, connection, mut link, queued) = blocked_websocket(&mut probe).await;
  device.send(Message::Close(None)).await.expect("send");
  ended(&mut link).await;

  let (mut arrived, mut answered) = (Vec::new(), false);
  while let Some(message) = device.next().await {
    match message.expect("an orderly end") {
      | Message::Close(_) => answered = true,
      | frame => arrived.extend(frame.into_data()),
    }
  }
  assert!(answered, "the gateway answers the close message");
  assert!(queued.starts_with(&arrived) && arrived.len() < queued.len(), "{} bytes arrived", arrived.len());
  connection.await.expect("the connection ends");
  drop(link);
  probe.stop().await;
}

/// The gateway stops while the device has yet to read. Its task is aborted, and it drops the link.
#[tokio::test]
async fn a_gateway_that_stops_still_lets_a_half_closed_connection_write_its_queue() {
  let mut probe = Probe::start("stopped-gateway");
  let listener = listen();
  let mut device = connect(&listener).await;
  let actor = probe.actor().downgrade();
  let server = LinkServer::new(lent(listener), AcceptMode::default(), LARGE, actor, probe.system_end(), probe.log());
  let server = tokio::spawn(server.run());
  device.write_all(&encoded(&handshake())).await.expect("write");
  let mut link = opened(&mut probe).await;
  let queued = fill(&mut link);
  device.shutdown().await.expect("end the sending side");
  ended(&mut link).await;

  server.abort();
  assert!(server.await.is_err_and(|error| error.is_cancelled()));
  drop(link);
  let mut bytes = Vec::new();
  device.read_to_end(&mut bytes).await.expect("an orderly end");
  assert!(bytes == queued, "{} of {} bytes arrived", bytes.len(), queued.len());
  probe.stop().await;
}

/// Nobody reads, so only the end of the actor system can end the connection.
#[tokio::test]
async fn the_end_of_the_actor_system_ends_the_last_writes() {
  let mut probe = Probe::start("ended-system");
  let (mut device, gateway) = connected().await;
  device.write_all(&encoded(&handshake())).await.expect("write");
  let (connection, mut link) = served(gateway, LARGE, &mut probe).await;
  let queued = fill(&mut link);
  device.shutdown().await.expect("end the sending side");
  ended(&mut link).await;
  drop(link);
  yield_now().await;
  assert!(!connection.is_finished(), "the device may take its time");

  probe.stop().await;
  connection.await.expect("the connection ends");
  let mut device = device.into_std().expect("a socket that does not block");
  let mut arrived = Vec::new();
  let end = device.read_to_end(&mut arrived).map_err(|error| error.kind());
  assert!(matches!(end, Err(ErrorKind::ConnectionReset | ErrorKind::WouldBlock)), "no orderly end: {end:?}");
  assert!(arrived.len() < queued.len(), "all {} bytes arrived", queued.len());
}

#[tokio::test]
async fn only_a_session_that_stops_resets_its_connection() {
  let mut probe = Probe::start("stopped-session");
  for stops in [true, false] {
    let (mut device, gateway) = connected().await;
    device.write_all(&encoded(&handshake())).await.expect("write");
    let (connection, mut link) = served(gateway, PROFILE, &mut probe).await;
    if stops {
      link.start_turn();
      let mut session = EdgeGatewaySession::new(PROFILE, EdgeOfflinePolicy::DropNewest);
      assert_eq!(session.open(link), []);
      device.read_u8().await.expect("the acknowledgement");
      assert_eq!(session.stop(), []);
    } else {
      link.close();
    }
    connection.await.expect("the connection ends");
    let end = device.read_to_end(&mut Vec::new()).await.map_err(|error| error.kind());
    assert_eq!(end, if stops { Err(ErrorKind::ConnectionReset) } else { Ok(0) }, "stops: {stops}");
  }
  probe.stop().await;
}

#[tokio::test]
async fn half_a_frame_before_the_end_resets_the_connection() {
  let mut probe = Probe::start("half-a-frame");
  let (mut device, gateway) = connected().await;
  device.write_all(&encoded(&handshake())).await.expect("write");
  let (connection, mut link) = served(gateway, LARGE, &mut probe).await;

  device.write_all(&encoded(&handshake())[..3]).await.expect("write");
  device.shutdown().await.expect("end the sending side");
  connection.await.expect("the connection ends");
  let end = device.read(&mut [0]).await.map_err(|error| error.kind());
  assert_eq!(end, Err(ErrorKind::ConnectionReset));
  ended(&mut link).await;
  probe.stop().await;
}

/// macOS may not tell a device of the reset if the device has ended its sending side and has no room
/// for more bytes. Plain sockets without any code of fraktor show the same. So this test looks only at
/// what arrives.
#[tokio::test]
async fn half_a_frame_before_the_end_costs_the_frames_in_the_queue() {
  let mut probe = Probe::start("half-a-frame-with-a-queue");
  let (mut device, gateway) = connected().await;
  device.write_all(&encoded(&handshake())).await.expect("write");
  let (connection, mut link) = served(gateway, LARGE, &mut probe).await;
  let queued = fill(&mut link);

  device.write_all(&encoded(&handshake())[..3]).await.expect("write");
  device.shutdown().await.expect("end the sending side");
  connection.await.expect("the connection ends although the device does not read");
  let mut device = device.into_std().expect("a socket that does not block");
  let mut arrived = Vec::new();
  let end = device.read_to_end(&mut arrived).map_err(|error| error.kind());
  assert!(matches!(end, Err(ErrorKind::ConnectionReset | ErrorKind::WouldBlock)), "no orderly end: {end:?}");
  assert!(arrived.len() < queued.len(), "all {} bytes arrived", queued.len());
  ended(&mut link).await;
  probe.stop().await;
}

/// The device uses all its credit before the actor looks again.
#[tokio::test]
async fn a_new_connection_leaves_no_message_of_the_old_one_behind() {
  let mut probe = Probe::start("arrived-messages");
  let (mut device, gateway) = connected().await;
  let greeting = EdgeFrame::new(1, EdgeFrameKind::Handshake, vec![0, 64, 0, 64]);
  let message = |number: u16| EdgeFrame::new(u32::from(number) + 1, EdgeFrameKind::Data, vec![0, 0, 0, 1, 7]);
  device.write_all(&encoded(&greeting)).await.expect("write");
  let (connection, mut link) = served(gateway, LARGE, &mut probe).await;
  link.start_turn();
  let mut session = EdgeGatewaySession::new(LARGE, EdgeOfflinePolicy::DropNewest);
  assert_eq!(session.open(link), []);
  device.read_u8().await.expect("the acknowledgement");
  // The end of the connection shows that every frame before it has found a place in the queue.
  let mut bytes: Vec<_> = (1..=LARGE.initial_credits()).flat_map(|number| encoded(&message(number))).collect();
  bytes.extend(OVERSIZED);
  device.write_all(&bytes).await.expect("write");
  connection.await.expect("the connection ends");

  let (mut device, gateway) = connected().await;
  device.write_all(&encoded(&greeting)).await.expect("write");
  let (_new, mut link) = served(gateway, LARGE, &mut probe).await;
  link.start_turn();
  assert_eq!(session.open(link).len(), usize::from(LARGE.initial_credits()));
  probe.stop().await;
}

/// More frames arrive at once than the actor leaves unread, and a message with credit is the last one.
#[tokio::test]
async fn a_new_connection_leaves_no_frame_of_the_last_read_behind() {
  let mut probe = Probe::start("last-read");
  let (mut device, gateway) = connected().await;
  device.write_all(&encoded(&handshake())).await.expect("write");
  let (_old, mut link) = served(gateway, PROFILE, &mut probe).await;
  link.start_turn();
  let mut session = EdgeGatewaySession::new(PROFILE, EdgeOfflinePolicy::DropNewest);
  assert_eq!(session.open(link), []);
  assert!(matches!(probe.next().await, Some(LinkEvent::Ready)), "the acknowledgement has been written");
  session.link_mut().expect("a link").start_turn();
  let last = CHUNK_FRAMES as u32 - 4;
  let mut bytes: Vec<_> =
    (2..last).flat_map(|seq| encoded(&EdgeFrame::new(seq, EdgeFrameKind::Ping, Vec::new()))).collect();
  bytes.extend(encoded(&EdgeFrame::new(last, EdgeFrameKind::Data, vec![0, 0, 0, 1, 7])));
  assert!(bytes.len() <= READ_BYTES, "one read takes everything");
  device.write_all(&bytes).await.expect("write");
  assert!(matches!(probe.next().await, Some(LinkEvent::Ready)), "the frames have arrived");

  let (mut device, gateway) = connected().await;
  device.write_all(&encoded(&handshake())).await.expect("write");
  let (_new, mut link) = served(gateway, PROFILE, &mut probe).await;
  link.start_turn();
  assert_eq!(session.open(link).len(), 1);
  probe.stop().await;
}

/// The connection has ended before the actor looks at it for the first time.
#[tokio::test]
async fn a_message_that_follows_the_greeting_outlives_its_connection() {
  let mut probe = Probe::start("short-visit");
  let (mut device, gateway) = connected().await;
  let message = EdgeFrame::new(2, EdgeFrameKind::Data, vec![0, 0, 0, 1, 7]);
  let bytes = [encoded(&handshake()), encoded(&message), OVERSIZED.to_vec()].concat();
  device.write_all(&bytes).await.expect("write");
  let (connection, mut link) = served(gateway, PROFILE, &mut probe).await;
  connection.await.expect("the connection ends");

  link.start_turn();
  let mut session = EdgeGatewaySession::new(PROFILE, EdgeOfflinePolicy::DropNewest);
  assert_eq!(session.open(link), []);
  assert_eq!(session.exchange().len(), 1);
  assert!(!session.is_connected());
  probe.stop().await;
}

/// macOS refuses socket options once the peer has reset the connection, but still hands over what had
/// arrived.
#[cfg(target_os = "macos")]
#[tokio::test]
async fn a_device_that_has_already_left_is_still_heard() {
  let (mut device, gateway) = connected().await;
  device.write_all(&encoded(&handshake())).await.expect("write");
  device.set_zero_linger().expect("linger");
  drop(device);
  let greeted = greet_raw(gateway, PROFILE, Arc::new(Semaphore::new(1))).await.expect("a greeting");
  assert_eq!(greeted.first, handshake());
}

/// The clock is virtual. It moves on to the next timer once nothing else can happen.
#[tokio::test(start_paused = true)]
async fn a_connection_that_never_greets_is_closed_after_the_connect_timeout() {
  let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
  let address = listener.local_addr().expect("address");
  let probe = Probe::start("silent-connection");
  tokio::spawn(
    LinkServer::new(
      lent(listener),
      AcceptMode::default(),
      PROFILE,
      ActorRef::ignore().downgrade(),
      probe.system_end(),
      probe.log(),
    )
    .run(),
  );

  let start = Instant::now();
  let mut silent = TcpStream::connect(address).await.expect("connect");
  let end = silent.read(&mut [0]).await.map_err(|error| error.kind());
  assert_eq!(end, Err(ErrorKind::ConnectionReset), "the gateway aborts the connection");
  assert!(start.elapsed() >= connect_timeout(PROFILE));
  probe.stop().await;
}

/// Returns the size of the future that greets a device, and what it brings.
async fn measured_greeting() -> (usize, Greeted) {
  let (mut device, gateway) = connected().await;
  device.write_all(&encoded(&handshake())).await.expect("write");
  let greeting = Box::pin(greet(gateway, AcceptMode::default(), PROFILE, Arc::new(Semaphore::new(1)), None));
  (size_of_val(&*greeting), greeting.await.expect("a greeting"))
}

/// Each future that the read buffer goes through would hold it again if it were inline (#4253).
/// `clippy::large_futures` sees only futures that are awaited, and the gateway spawns these.
#[tokio::test]
async fn the_futures_of_a_connection_stay_small() {
  let probe = Probe::start("future-sizes");
  let (greeting, served) = measured_greeting().await;
  let (_, attached) = measured_greeting().await;
  let serving = size_of_val(&served.serve(PROFILE, Arc::new(probe.waker()), probe.system_end()));
  let attaching = size_of_val(&attach_and_serve(attached, probe.actor().downgrade(), PROFILE, probe.system_end()));

  for (name, size) in [("greet", greeting), ("serve", serving), ("attach_and_serve", attaching)] {
    assert!(size < READ_BYTES, "{name} takes {size} bytes: {:?}", (greeting, serving, attaching));
  }
  probe.stop().await;
}
