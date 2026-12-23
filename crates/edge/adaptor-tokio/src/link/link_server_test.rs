// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

// Links the execution host that the actor kernel needs.
use fraktor_actor as _;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_edge_domain::EdgeProfile;
use fraktor_edge_kernel::wire::EdgeWireCodec;
use fraktor_edge_port::{
  frame::{EdgeFrame, EdgeFrameKind},
  EdgeCodecPort, EdgeLinkError, EdgeLinkPort,
};
use tokio::{
  io::{AsyncReadExt, AsyncWriteExt},
  net::{TcpListener, TcpStream},
  sync::Semaphore,
  task::{yield_now, JoinHandle},
  time::Instant,
};

use super::{
  super::probe_test::Probe, connect_timeout, greet, send, LinkEvent, LinkServer, OutboundQueue, TokioEdgeLink,
};

const PROFILE: EdgeProfile = EdgeProfile::constrained();
/// Header of a frame above the size limit, which ends the connection.
const OVERSIZED: [u8; 7] = [4, 0, 0, 0, 0, 0xff, 0xff];

fn handshake() -> EdgeFrame {
  EdgeFrame::new(1, EdgeFrameKind::Handshake, vec![0, 8, 0, 8])
}

fn encoded(frame: &EdgeFrame) -> Vec<u8> {
  let mut bytes = Vec::new();
  EdgeWireCodec::new(PROFILE).encode(frame, &mut bytes).expect("a frame within the limits");
  bytes
}

/// Returns the two ends of a connection.
async fn connected() -> (TcpStream, TcpStream) {
  let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
  let device = TcpStream::connect(listener.local_addr().expect("address")).await.expect("connect");
  let (gateway, _) = listener.accept().await.expect("accept");
  (device, gateway)
}

/// Serves `gateway` once it has greeted, and returns the task and the offered link.
async fn served(gateway: TcpStream, probe: &mut Probe) -> (JoinHandle<()>, TokioEdgeLink) {
  let greeted = greet(gateway, PROFILE, Arc::new(Semaphore::new(1))).await.expect("a greeting");
  let connection = tokio::spawn(greeted.serve(PROFILE, Arc::new(probe.waker())));
  match probe.next().await {
    | Some(LinkEvent::Opened(link, _offer)) => (connection, link),
    | Some(LinkEvent::Ready) | None => panic!("the connection was not offered first"),
  }
}

#[tokio::test]
async fn the_actor_is_woken_once_the_send_queue_has_been_written() {
  let mut probe = Probe::start("written-queue");
  let (mut device, gateway) = connected().await;
  let (_read, write) = gateway.into_split();
  let (queue, queued) = OutboundQueue::new(PROFILE);
  let message = EdgeFrame::new(1, EdgeFrameKind::Data, vec![0, 0, 0, 1, 7]);
  for _ in 0..PROFILE.initial_credits() {
    assert_eq!(queue.push(message.clone()), Ok(()));
  }
  assert_eq!(queue.push(message.clone()), Err(EdgeLinkError::Backpressure), "every slot is taken");
  drop(queue);

  send(queued, write, EdgeWireCodec::new(PROFILE), &probe.waker()).await.expect("write");
  assert!(matches!(probe.events_so_far().await[..], [LinkEvent::Ready]));
  let mut bytes = Vec::new();
  device.read_to_end(&mut bytes).await.expect("read");
  assert_eq!(bytes, encoded(&message).repeat(PROFILE.initial_credits().into()));
  probe.stop().await;
}

#[tokio::test]
async fn the_actor_is_woken_when_a_connection_ends_and_takes_what_had_arrived() {
  let mut probe = Probe::start("ended-connection");
  let (mut device, gateway) = connected().await;
  device.write_all(&[encoded(&handshake()), OVERSIZED.to_vec()].concat()).await.expect("write");
  let (connection, mut link) = served(gateway, &mut probe).await;

  connection.await.expect("the connection ends");
  assert!(matches!(probe.events_so_far().await[..], [LinkEvent::Ready]));
  link.start_turn();
  assert_eq!(link.try_recv_frame(), Ok(Some(handshake())));
  assert_eq!(link.try_recv_frame(), Err(EdgeLinkError::Closed));
  probe.stop().await;
}

#[tokio::test]
async fn a_device_that_ends_its_sending_side_still_gets_the_frames_in_the_queue() {
  let mut probe = Probe::start("half-closed-connection");
  let (mut device, gateway) = connected().await;
  device.write_all(&encoded(&handshake())).await.expect("write");
  let (connection, mut link) = served(gateway, &mut probe).await;
  let message = EdgeFrame::new(1, EdgeFrameKind::Data, vec![7; PROFILE.max_frame_bytes().into()]);
  // The device does not read, so the buffers of the operating system fill up, and then the queue.
  let (mut accepted, mut refused) = (0, 0);
  while refused < 10 {
    if link.send_frame(&message).is_ok() {
      (accepted, refused) = (accepted + 1, 0);
    } else {
      refused += 1;
      yield_now().await;
    }
  }

  device.shutdown().await.expect("end the sending side");
  loop {
    link.start_turn();
    match link.try_recv_frame() {
      | Err(error) => break assert_eq!(error, EdgeLinkError::Closed),
      | Ok(_) => yield_now().await,
    }
  }
  let ping = EdgeFrame::new(2, EdgeFrameKind::Ping, Vec::new());
  assert_eq!(link.send_frame(&ping), Err(EdgeLinkError::Backpressure), "a later frame is refused");
  drop(link);
  let mut bytes = Vec::new();
  device.read_to_end(&mut bytes).await.expect("read");
  assert_eq!(bytes.len(), accepted * encoded(&message).len());
  connection.await.expect("the connection ends");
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
  let greeted = greet(gateway, PROFILE, Arc::new(Semaphore::new(1))).await.expect("a greeting");
  assert_eq!(greeted.first, handshake());
}

/// The clock is virtual. It moves on to the next timer once nothing else can happen.
#[tokio::test(start_paused = true)]
async fn a_connection_that_never_greets_is_closed_after_the_connect_timeout() {
  let listener = Arc::new(TcpListener::bind("127.0.0.1:0").await.expect("bind"));
  let address = listener.local_addr().expect("address");
  tokio::spawn(LinkServer::new(listener, PROFILE, ActorRef::ignore().downgrade()).run());

  let start = Instant::now();
  let mut silent = TcpStream::connect(address).await.expect("connect");
  assert_eq!(silent.read(&mut [0]).await.expect("read"), 0, "the gateway closes the connection");
  assert!(start.elapsed() >= connect_timeout(PROFILE));
}
