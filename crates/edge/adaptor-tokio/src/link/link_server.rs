// SPDX-License-Identifier: Apache-2.0

//! Task that accepts connections and moves their frames.

#[cfg(test)]
#[path = "link_server_test.rs"]
mod tests;

use std::{io, pin::pin, sync::Arc, time::Duration};

use fraktor_actor_kernel::kernel::actor::actor_ref::WeakActorRef;
use fraktor_edge_domain::EdgeProfile;
use fraktor_edge_kernel::wire::{EdgeFrameDecoder, EdgeWireCodec};
use fraktor_edge_port::{frame::EdgeFrame, EdgeCodecPort};
use tokio::{
  io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
  net::{
    tcp::{ReadHalf, WriteHalf},
    TcpListener, TcpStream,
  },
  select,
  sync::{
    mpsc::{channel, Sender, UnboundedReceiver},
    oneshot, OwnedSemaphorePermit, Semaphore,
  },
  task::{yield_now, JoinSet},
  time::timeout,
};

use super::{LinkEvent, LinkWaker, OutboundQueue, QueuedFrame, TokioEdgeLink};

const READ_BYTES: usize = 4096;
/// The actor has dropped the link without closing it.
const ACTOR_GONE: io::ErrorKind = io::ErrorKind::BrokenPipe;
/// The device has ended its sending side after a complete frame.
const DEVICE_ENDED: io::ErrorKind = io::ErrorKind::UnexpectedEof;
/// The device has sent bytes that do not form a frame, or has ended its sending side within one.
const NOT_A_FRAME: io::ErrorKind = io::ErrorKind::InvalidData;

/// Accepts the connections of one edge device and offers each to the actor after its first frame.
///
/// The actor decides whether a connection takes the place of the current one. A connection that
/// stays silent delays neither the others nor the current one.
pub(crate) struct LinkServer {
  listener: Arc<TcpListener>,
  profile: EdgeProfile,
  actor: WeakActorRef,
}

impl LinkServer {
  pub(crate) const fn new(listener: Arc<TcpListener>, profile: EdgeProfile, actor: WeakActorRef) -> Self {
    Self { listener, profile, actor }
  }

  /// Runs until the task is aborted. Connections that are still open are then reset.
  pub(crate) async fn run(self) {
    // The actor looks at one offered connection at a time.
    let offer = Arc::new(Semaphore::new(1));
    let mut greetings = JoinSet::<io::Result<Greeted>>::new();
    let mut connections = JoinSet::new();
    loop {
      select! {
        // A connection that has greeted no longer waits, so it must not count when the next one comes.
        biased;
        Some(greeting) = greetings.join_next() => if let Ok(Ok(greeted)) = greeting {
          let waker = Arc::new(LinkWaker::new(self.actor.clone()));
          connections.spawn(greeted.serve(self.profile, waker));
        },
        Some(_) = connections.join_next() => {},
        stream = self.accept() => {
          let waiting = u16::try_from(greetings.len()).unwrap_or(u16::MAX);
          if self.profile.admits_connection(waiting) {
            greetings.spawn(greet(stream, self.profile, Arc::clone(&offer)));
          }
        },
      }
    }
  }

  async fn accept(&self) -> TcpStream {
    loop {
      match self.listener.accept().await {
        | Ok((stream, _)) => return stream,
        | Err(_) => yield_now().await,
      }
    }
  }
}

const fn connect_timeout(profile: EdgeProfile) -> Duration {
  Duration::from_millis(profile.connect_timeout_millis() as u64)
}

/// Number of received frames that wait for the actor: the messages that the device has credit for, and
/// as many control frames as the other direction holds.
fn inbound_frames(profile: EdgeProfile) -> usize {
  usize::from(profile.initial_credits()) + usize::from(profile.max_outbound_queue())
}

/// Socket that is reset when it is dropped, unless the connection has come to its end.
struct Connection {
  stream: TcpStream,
  ended: bool,
}

impl Connection {
  /// Closes the socket. The operating system still delivers what has been written.
  fn close(mut self) {
    self.ended = true;
  }
}

impl Drop for Connection {
  fn drop(&mut self) {
    if !self.ended {
      // Some systems refuse this once the peer has left, and then there is nobody to tell.
      self.stream.set_zero_linger().unwrap_or_default();
    }
  }
}

/// Connection that has delivered its first frame, and may be offered to the actor.
struct Greeted {
  first: EdgeFrame,
  connection: Connection,
  reader: FrameReader,
  offer: OwnedSemaphorePermit,
}

/// Waits for the first frame and for the turn to be offered, at most for the connect timeout.
async fn greet(stream: TcpStream, profile: EdgeProfile, offer: Arc<Semaphore>) -> io::Result<Greeted> {
  let mut connection = Connection { stream, ended: false };
  // Some systems refuse this once the peer has left. The connection goes on without it.
  connection.stream.set_nodelay(true).unwrap_or_default();
  let mut reader = FrameReader { decoder: EdgeFrameDecoder::new(profile), chunk: [0; READ_BYTES] };
  timeout(connect_timeout(profile), async {
    let first = reader.next(&mut connection.stream).await?;
    let offer = offer.acquire_owned().await.map_err(io::Error::other)?;
    Ok(Greeted { first, connection, reader, offer })
  })
  .await?
}

impl Greeted {
  /// Moves frames until either side ends the connection.
  ///
  /// A device that ends only its sending side still gets the frames that are in the send queue,
  /// however long that takes, unless the actor gives the link up. A device that sends anything but
  /// frames is reset at once, and so is every device once the actor has gone.
  async fn serve(self, profile: EdgeProfile, waker: Arc<LinkWaker>) {
    let Self { first, mut connection, reader, offer } = self;
    let (inbound, received) = channel(inbound_frames(profile));
    let (queue, outbound) = OutboundQueue::new(profile);
    let queue = Arc::new(queue);
    let (closed, mut given_up) = oneshot::channel();
    if inbound.send(first).await.is_err() {
      return;
    }
    waker.tell(LinkEvent::Opened(TokioEdgeLink::new(Arc::clone(&queue), received, closed, Arc::clone(&waker)), offer));
    let closes = {
      let (read, write) = connection.stream.split();
      let mut sending = pin!(send(outbound, write, EdgeWireCodec::new(profile), &waker));
      let end = select! {
        received = receive(reader, read, &inbound, &waker) => received,
        sent = &mut sending => sent,
        closed = &mut given_up => closed.map_err(|_| ACTOR_GONE.into()),
      }
      .map_err(|error| error.kind());
      // New messages wait for the next connection. The link reports the end once the actor has taken
      // every frame that arrived before it.
      queue.close();
      drop((queue, inbound));
      waker.wake();
      match end {
        | Err(NOT_A_FRAME | ACTOR_GONE) => false,
        | Err(DEVICE_ENDED) => select! {
          // The link lets go of the queue when it reports the end, so the queue ends after its last
          // frame.
          _ = sending => true,
          closed = given_up => closed.is_ok(),
        },
        | _ => true,
      }
    };
    if closes {
      connection.close();
    }
  }
}

struct FrameReader {
  decoder: EdgeFrameDecoder,
  chunk: [u8; READ_BYTES],
}

impl FrameReader {
  async fn next(&mut self, read: &mut (impl AsyncRead + Unpin)) -> io::Result<EdgeFrame> {
    loop {
      if let Some(frame) = self.decoder.next_frame().map_err(|error| io::Error::new(NOT_A_FRAME, error))? {
        return Ok(frame);
      }
      match read.read(&mut self.chunk).await? {
        | 0 if self.decoder.is_empty() => return Err(DEVICE_ENDED.into()),
        | 0 => return Err(NOT_A_FRAME.into()),
        | count => self.decoder.push(&self.chunk[..count]),
      }
    }
  }
}

async fn receive(
  mut reader: FrameReader,
  mut read: ReadHalf<'_>,
  inbound: &Sender<EdgeFrame>,
  waker: &LinkWaker,
) -> io::Result<()> {
  loop {
    let frame = reader.next(&mut read).await?;
    inbound.send(frame).await.map_err(io::Error::other)?;
    waker.wake();
  }
}

async fn send(
  mut outbound: UnboundedReceiver<QueuedFrame>,
  mut write: WriteHalf<'_>,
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
    if outbound.is_empty() {
      waker.wake();
    }
  }
  Ok(())
}
