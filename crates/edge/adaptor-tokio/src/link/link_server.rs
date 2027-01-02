// SPDX-License-Identifier: Apache-2.0

//! Task that accepts raw TCP, TLS, or WebSocket connections and moves their frames.

#[cfg(test)]
#[path = "link_server_test.rs"]
mod tests;

use std::{io, pin::pin, sync::Arc, time::Duration};

use fraktor_actor_kernel::kernel::actor::{
  actor_ref::WeakActorRef,
  actor_system::{RejectedExecutionError, WeakActorSystem},
  logging::LogPublisher,
};
use fraktor_edge_domain::{
  accept::{EdgeAcceptFailure, EdgeAcceptRetry},
  EdgeProfile,
};
use fraktor_edge_kernel::wire::{EdgeFrameDecoder, EdgeWireCodec};
use fraktor_edge_port::{
  frame::{EdgeFrame, EdgeFrameKind},
  EdgeCodecPort,
};
use tokio::{
  io::{split, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
  net::TcpStream,
  select, spawn,
  sync::{
    mpsc::{channel, PermitIterator, Sender, UnboundedReceiver},
    oneshot, watch, OwnedSemaphorePermit, Semaphore,
  },
  task::JoinSet,
  time::{sleep, timeout},
};

use super::{
  transport_stream::TransportStream, AcceptMode, LinkEvent, LinkWaker, ListenerLease, OutboundQueue, QueuedFrame,
  TokioEdgeLink,
};
use crate::hub::{EdgeAuthenticator, EdgeDeviceId, HubAttach};

const READ_BYTES: usize = 4096;
/// Bytes of a frame without a payload: its number, its kind, and the length of the payload.
const HEADER_BYTES: usize = 7;
/// Most frames that one read can complete. The first may have begun in an earlier one.
const CHUNK_FRAMES: usize = READ_BYTES / HEADER_BYTES + 1;
/// The actor has dropped the link without closing it.
const ACTOR_GONE: io::ErrorKind = io::ErrorKind::BrokenPipe;
/// The device has ended its sending side after a complete frame.
const DEVICE_ENDED: io::ErrorKind = io::ErrorKind::UnexpectedEof;
/// The device has sent bytes that do not form a frame, or has ended its sending side within one.
const NOT_A_FRAME: io::ErrorKind = io::ErrorKind::InvalidData;

/// Where accepted connections are offered once greeted.
enum LinkTarget {
  /// Single-device gateway actor.
  Single(WeakActorRef),
  /// Multi-device hub actor that resolves or spawns one proxy actor per authenticated device.
  Hub { actor: WeakActorRef, authenticator: EdgeAuthenticator },
}

/// Accepts raw TCP, TLS, or WebSocket connections and offers each to its target actor after its first frame.
///
/// The target actor decides whether a connection takes the place of the current one. A connection
/// that stays silent does not delay the current one. It takes one of the places to wait, and a new
/// connection is closed while all of them are taken.
pub(crate) struct LinkServer {
  listener: ListenerLease,
  mode: AcceptMode,
  profile: EdgeProfile,
  target: LinkTarget,
  system: SystemEnd,
  /// Log of the actor that owns the listener.
  log: LogPublisher,
}

impl LinkServer {
  pub(crate) const fn new(
    listener: ListenerLease,
    mode: AcceptMode,
    profile: EdgeProfile,
    actor: WeakActorRef,
    system: SystemEnd,
    log: LogPublisher,
  ) -> Self {
    Self { listener, mode, profile, target: LinkTarget::Single(actor), system, log }
  }

  pub(crate) const fn for_hub(
    listener: ListenerLease,
    mode: AcceptMode,
    profile: EdgeProfile,
    hub: WeakActorRef,
    authenticator: EdgeAuthenticator,
    system: SystemEnd,
    log: LogPublisher,
  ) -> Self {
    Self { listener, mode, profile, target: LinkTarget::Hub { actor: hub, authenticator }, system, log }
  }

  /// Runs until the task is aborted or the actor has closed the listener. Connections that wait to
  /// greet are then reset. One that has been offered goes on, and ends with its link.
  pub(crate) async fn run(self) {
    // The actor looks at one offered connection at a time.
    let offer = Arc::new(Semaphore::new(1));
    let mut greetings = JoinSet::<io::Result<Greeted>>::new();
    // A greeting must not cut the rest after a failure short, so the same future goes on after it.
    let mut accepting = pin!(self.accept());
    loop {
      select! {
        // A connection that has greeted no longer waits, so it must not count when the next one comes.
        biased;
        Some(greeting) = greetings.join_next() => if let Ok(Ok(greeted)) = greeting {
          self.dispatch_greeted(greeted);
        },
        accepted = &mut accepting => {
          let Some(stream) = accepted else {
            return;
          };
          accepting.set(self.accept());
          let waiting = u16::try_from(greetings.len()).unwrap_or(u16::MAX);
          if self.profile.admits_connection(waiting) {
            let auth = match &self.target {
              | LinkTarget::Single(_) => None,
              | LinkTarget::Hub { authenticator, .. } => Some(Arc::clone(authenticator)),
            };
            greetings.spawn(greet(stream, self.mode.clone(), self.profile, Arc::clone(&offer), auth));
          }
        },
      }
    }
  }

  fn dispatch_greeted(&self, greeted: Greeted) {
    let profile = self.profile;
    let system = self.system.clone();
    match &self.target {
      | LinkTarget::Single(actor) => {
        let waker = Arc::new(LinkWaker::new(actor.clone()));
        spawn(greeted.serve(profile, waker, system));
      },
      | LinkTarget::Hub { actor, .. } => {
        let hub = actor.clone();
        spawn(attach_and_serve(greeted, hub, profile, system));
      },
    }
  }

  /// Waits for the next connection. A listener that fails stays ready, so it rests between two tries.
  /// Returns `None` once the listener is closed.
  async fn accept(&self) -> Option<TcpStream> {
    loop {
      let error = match self.listener.accept().await? {
        | Ok(stream) => return Some(stream),
        | Err(error) => error,
      };
      match accept_failure(&error).retry() {
        | EdgeAcceptRetry::AtOnce => {},
        | EdgeAcceptRetry::AfterRest { millis } => {
          self.report(error, millis);
          sleep(Duration::from_millis(millis.into())).await;
        },
      }
    }
  }

  fn report(&self, error: io::Error, rest_millis: u32) {
    let address = self.listener.address().map_or_else(|| "unknown".to_owned(), |address| address.to_string());
    let template = "Accept error: could not accept new connection on [{}], next try in [{} ms]";
    self.log.error(Arc::new(error), template, &[address, rest_millis.to_string()]);
  }
}

/// Tells a connection that its device gave up from a failure of the listener.
///
/// Windows has the error `WSAECONNRESET` for such a connection, and the other systems `ECONNABORTED`.
fn accept_failure(error: &io::Error) -> EdgeAcceptFailure {
  match error.kind() {
    | io::ErrorKind::ConnectionAborted | io::ErrorKind::ConnectionReset => EdgeAcceptFailure::ConnectionAborted,
    | _ => EdgeAcceptFailure::Listener,
  }
}

async fn attach_and_serve(greeted: Greeted, hub: WeakActorRef, profile: EdgeProfile, system: SystemEnd) {
  let Some(device_id) = greeted.device_id.clone() else {
    return;
  };
  let Some(hub_ref) = hub.upgrade() else {
    return;
  };
  let (reply, attached) = oneshot::channel();
  hub_ref.tell(HubAttach { device_id, reply }, hub_ref.no_sender());
  let Ok(proxy_weak) = attached.await else {
    return;
  };
  let waker = Arc::new(LinkWaker::new(proxy_weak));
  greeted.serve(profile, waker, system).await;
}

const fn connect_timeout(profile: EdgeProfile) -> Duration {
  Duration::from_millis(profile.connect_timeout_millis() as u64)
}

/// Number of received frames with which the gateway still reads on: the messages that the device has
/// credit for, and as many control frames as the other direction holds.
fn inbound_frames(profile: EdgeProfile) -> usize {
  usize::from(profile.initial_credits()) + usize::from(profile.max_outbound_queue())
}

/// Tells when the actor system has terminated.
#[derive(Clone)]
pub(crate) struct SystemEnd(watch::Receiver<()>);

impl SystemEnd {
  /// # Errors
  /// Returns [`RejectedExecutionError`] if `system` is already terminating.
  pub(crate) fn of(system: &WeakActorSystem) -> Result<Self, RejectedExecutionError> {
    let (running, end) = watch::channel(());
    system.register_on_termination(move || drop(running))?;
    Ok(Self(end))
  }

  async fn reached(mut self) {
    // Nothing is ever sent, so this waits until the sender is dropped.
    while self.0.changed().await.is_ok() {}
  }
}

/// Socket that is reset when it is dropped, unless the connection has come to its end.
struct Connection {
  stream: Option<TransportStream>,
  ended: bool,
}

impl Connection {
  const fn new(stream: TransportStream) -> Self {
    Self { stream: Some(stream), ended: false }
  }

  /// Closes the socket. The operating system still delivers what has been written.
  fn close(mut self) {
    self.ended = true;
  }
}

impl Drop for Connection {
  fn drop(&mut self) {
    if !self.ended {
      if let Some(stream) = &self.stream {
        stream.set_zero_linger();
      }
    }
  }
}

/// Connection that has delivered its first frame, and may be offered to the actor.
struct Greeted {
  first: EdgeFrame,
  device_id: Option<EdgeDeviceId>,
  connection: Connection,
  reader: FrameReader,
  offer: OwnedSemaphorePermit,
}

async fn greet(
  stream: TcpStream,
  mode: AcceptMode,
  profile: EdgeProfile,
  offer: Arc<Semaphore>,
  authenticator: Option<EdgeAuthenticator>,
) -> io::Result<Greeted> {
  // Some systems refuse this once the peer has left. The connection goes on without it.
  stream.set_nodelay(true).unwrap_or_default();
  let mut reader = FrameReader::new(profile);
  timeout(connect_timeout(profile), async {
    let mut connection = Connection::new(mode.accept(stream, profile).await?);
    let device_id = authenticate(&connection, authenticator)?;
    let first = read_first_frame(&mut connection, &mut reader, device_id.is_some()).await?;
    let offer = offer.acquire_owned().await.map_err(io::Error::other)?;
    Ok(Greeted { first, device_id, connection, reader, offer })
  })
  .await?
}

fn authenticate(connection: &Connection, authenticator: Option<EdgeAuthenticator>) -> io::Result<Option<EdgeDeviceId>> {
  let Some(authenticator) = authenticator else {
    return Ok(None);
  };
  let transport = connection.stream.as_ref().ok_or_else(|| io::Error::other("missing transport"))?;
  authenticator(&transport.peer_info()?)
    .map(Some)
    .ok_or_else(|| io::Error::new(io::ErrorKind::PermissionDenied, "device authentication rejected"))
}

async fn read_first_frame(
  connection: &mut Connection,
  reader: &mut FrameReader,
  require_handshake: bool,
) -> io::Result<EdgeFrame> {
  let stream_ref = connection.stream.as_mut().ok_or_else(|| io::Error::other("missing transport"))?;
  let first = loop {
    match reader.next()? {
      | Some(frame) => break frame,
      | None => reader.read(stream_ref).await?,
    }
  };
  if require_handshake && first.kind() != EdgeFrameKind::Handshake {
    return Err(NOT_A_FRAME.into());
  }
  Ok(first)
}

impl Greeted {
  /// Moves frames until either side ends the connection.
  ///
  /// A device that ends only its sending side still gets the frames that are in the send queue,
  /// however long that takes and even if the actor stops, unless the actor closes the link or the
  /// actor system terminates. A device that sends anything but frames is reset at once, and so is
  /// every other device once the actor has gone.
  ///
  /// A WebSocket device cannot end only its sending side. Once it has closed, the frames that are
  /// still in the send queue are lost, and a write that it holds up is given up at once. Its close
  /// message is answered within the connect timeout, or the connection is reset.
  async fn serve(self, profile: EdgeProfile, waker: Arc<LinkWaker>, system: SystemEnd) {
    let Self { first, device_id: _, mut connection, mut reader, offer } = self;
    let (inbound, received) = channel(inbound_frames(profile) + CHUNK_FRAMES);
    let (queue, outbound) = OutboundQueue::new(profile);
    let queue = Arc::new(queue);
    let (closed, given_up) = oneshot::channel();
    if inbound.send(first).await.is_err() {
      return;
    }
    // The frames that came with the first one must be there before the actor can give the link up.
    let handed_over = match inbound.reserve_many(CHUNK_FRAMES).await {
      | Ok(room) => reader.hand_over(room),
      | Err(_) => return,
    };
    waker.tell(LinkEvent::Opened(TokioEdgeLink::new(Arc::clone(&queue), received, closed, Arc::clone(&waker)), offer));
    let Some(transport) = connection.stream.take() else {
      return;
    };
    let system_end = system.clone();
    let half_closes = transport.half_closes();
    let ctx =
      ServeContext { handed_over, reader, outbound, given_up, queue, inbound, profile, waker, system, half_closes };
    let (closes, restored) = match transport {
      | TransportStream::Plain(mut tcp) => {
        let (mut read, mut write) = tcp.split();
        let closes = ctx.run(&mut read, &mut write).await;
        (closes, TransportStream::Plain(tcp))
      },
      | layered @ (TransportStream::Tls(_) | TransportStream::WebSocket(_)) => {
        let (mut read, mut write) = split(layered);
        let closes = ctx.run(&mut read, &mut write).await && say_goodbye(&mut write, profile, system_end).await;
        (closes, read.unsplit(write))
      },
    };
    connection.stream = Some(restored);
    if closes {
      connection.close();
    }
  }
}

/// Tells the device that the TLS or WebSocket session ends, and returns whether the socket may close in order.
///
/// What is still buffered must be written first. A device that does not read would hold that up for
/// ever, so its connection is reset after the connect timeout.
async fn say_goodbye(write: &mut (impl AsyncWrite + Unpin), profile: EdgeProfile, system: SystemEnd) -> bool {
  select! {
    ended = timeout(connect_timeout(profile), write.shutdown()) => ended.is_ok(),
    () = system.reached() => false,
  }
}

struct ServeContext {
  handed_over: io::Result<()>,
  reader: FrameReader,
  outbound: UnboundedReceiver<QueuedFrame>,
  given_up: oneshot::Receiver<()>,
  queue: Arc<OutboundQueue>,
  inbound: Sender<EdgeFrame>,
  profile: EdgeProfile,
  waker: Arc<LinkWaker>,
  system: SystemEnd,
  /// Whether the device still takes frames after it has ended its sending side.
  half_closes: bool,
}

impl ServeContext {
  async fn run<R: AsyncRead + Unpin, W: AsyncWrite + Unpin>(self, read: &mut R, write: &mut W) -> bool {
    let Self { handed_over, reader, outbound, mut given_up, queue, inbound, profile, waker, system, half_closes } =
      self;
    let mut sending = pin!(send(outbound, write, EdgeWireCodec::new(profile), &waker));
    let end = select! {
      // A link that is gone also ends the other two, so its end must count first.
      biased;
      closed = &mut given_up => closed.map_err(|_| ACTOR_GONE.into()),
      received = receive(handed_over, reader, read, &inbound, &waker) => received,
      sent = &mut sending => sent,
    }
    .map_err(|error| error.kind());
    // New messages wait for the next connection. The link reports the end once the actor has taken
    // every frame that arrived before it.
    queue.close();
    drop((queue, inbound));
    waker.wake();
    match end {
      | Err(NOT_A_FRAME | ACTOR_GONE) => false,
      | Err(DEVICE_ENDED) if half_closes => select! {
        // The link lets go of the queue when it reports the end or is dropped, so the queue ends after
        // its last frame.
        _ = sending => true,
        Ok(()) = given_up => true,
        () = system.reached() => false,
      },
      | _ => true,
    }
  }
}

struct FrameReader {
  decoder: EdgeFrameDecoder,
  /// [`READ_BYTES`] on the heap. Each future that the reader goes through would hold an array again.
  chunk: Box<[u8]>,
}

impl FrameReader {
  fn new(profile: EdgeProfile) -> Self {
    Self { decoder: EdgeFrameDecoder::new(profile), chunk: vec![0; READ_BYTES].into_boxed_slice() }
  }

  fn next(&mut self) -> io::Result<Option<EdgeFrame>> {
    self.decoder.next_frame().map_err(|error| io::Error::new(NOT_A_FRAME, error))
  }

  /// Reads once. The caller has taken every complete frame before.
  async fn read(&mut self, read: &mut (impl AsyncRead + Unpin)) -> io::Result<()> {
    match read.read(&mut self.chunk).await? {
      | 0 if self.decoder.is_empty() => Err(DEVICE_ENDED.into()),
      | 0 => Err(NOT_A_FRAME.into()),
      | count => {
        self.decoder.push(&self.chunk[..count]);
        Ok(())
      },
    }
  }

  /// Gives every complete frame to the actor. It takes `room` for [`CHUNK_FRAMES`], so it never waits.
  fn hand_over(&mut self, room: PermitIterator<'_, EdgeFrame>) -> io::Result<()> {
    for place in room {
      match self.next()? {
        | Some(frame) => place.send(frame),
        | None => break,
      }
    }
    Ok(())
  }
}

/// Reads and hands frames over until the connection ends.
///
/// It waits for room before it reads, and not between a read and the last frame of it. So nothing that
/// has been read is lost when the actor gives the link up and this future is dropped.
async fn receive<R: AsyncRead + Unpin>(
  handed_over: io::Result<()>,
  mut reader: FrameReader,
  read: &mut R,
  inbound: &Sender<EdgeFrame>,
  waker: &LinkWaker,
) -> io::Result<()> {
  handed_over?;
  loop {
    let room = inbound.reserve_many(CHUNK_FRAMES).await.map_err(io::Error::other)?;
    reader.read(read).await?;
    let handed_over = reader.hand_over(room);
    waker.wake();
    handed_over?;
  }
}

async fn send<W: AsyncWrite + Unpin>(
  mut outbound: UnboundedReceiver<QueuedFrame>,
  write: &mut W,
  codec: EdgeWireCodec,
  waker: &LinkWaker,
) -> io::Result<()> {
  let mut bytes = Vec::new();
  while let Some((frame, slot)) = outbound.recv().await {
    // The device may answer a written frame with credit, so its slot must be free by then.
    drop(slot);
    bytes.clear();
    codec.encode(&frame, &mut bytes).map_err(io::Error::other)?;
    write.write_all(&bytes).await?;
    // A layered transport may keep a part that the socket had no room for.
    write.flush().await?;
    if outbound.is_empty() {
      waker.wake();
    }
  }
  Ok(())
}
