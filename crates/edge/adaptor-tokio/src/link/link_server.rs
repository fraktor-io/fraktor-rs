// SPDX-License-Identifier: Apache-2.0

//! Task that accepts connections and moves their frames.

#[cfg(test)]
#[path = "link_server_test.rs"]
mod tests;

use std::{collections::VecDeque, io, pin::pin, sync::Arc, time::Duration};

use fraktor_actor_kernel::kernel::actor::actor_ref::WeakActorRef;
use fraktor_edge_domain::EdgeProfile;
use fraktor_edge_kernel::wire::{EdgeFrameDecoder, EdgeWireCodec};
use fraktor_edge_port::{frame::EdgeFrame, EdgeCodecPort};
use tokio::{
  io::{AsyncReadExt, AsyncWriteExt},
  net::{
    tcp::{OwnedReadHalf, OwnedWriteHalf},
    TcpListener, TcpStream,
  },
  select,
  sync::{
    mpsc::{channel, Sender, UnboundedReceiver},
    OwnedSemaphorePermit, Semaphore,
  },
  task::{AbortHandle, JoinSet},
  time::{sleep, timeout},
};

use super::{LinkEvent, LinkWaker, OutboundQueue, QueuedFrame, TokioEdgeLink};

const INBOUND_FRAMES: usize = 16;
const READ_BYTES: usize = 4096;
/// Pause after a failed accept, which usually means that the process has no file descriptors left.
const ACCEPT_RETRY_DELAY: Duration = Duration::from_millis(100);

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

  /// Runs until the task is aborted.
  pub(crate) async fn run(self) {
    // The actor looks at one offered connection at a time.
    let offer = Arc::new(Semaphore::new(1));
    let mut greetings = JoinSet::new();
    let mut waiting = VecDeque::<AbortHandle>::new();
    let mut connections = JoinSet::new();
    loop {
      select! {
        stream = self.accept() => {
          waiting.retain(|greeting| !greeting.is_finished());
          let surplus = self.profile.surplus_connections(u16::try_from(waiting.len()).unwrap_or(u16::MAX));
          waiting.drain(..usize::from(surplus)).for_each(|oldest| oldest.abort());
          waiting.push_back(greetings.spawn(greet(stream, self.profile, Arc::clone(&offer))));
        },
        Some(greeting) = greetings.join_next() => if let Ok(Ok(greeted)) = greeting {
          let waker = Arc::new(LinkWaker::new(self.actor.clone()));
          connections.spawn(greeted.serve(self.profile, waker));
        },
        Some(_) = connections.join_next() => {},
      }
    }
  }

  async fn accept(&self) -> TcpStream {
    loop {
      match self.listener.accept().await {
        | Ok((stream, _)) => return stream,
        | Err(_) => sleep(ACCEPT_RETRY_DELAY).await,
      }
    }
  }
}

const fn connect_timeout(profile: EdgeProfile) -> Duration {
  Duration::from_millis(profile.connect_timeout_millis() as u64)
}

/// Connection that has delivered its first frame, and may be offered to the actor.
struct Greeted {
  first: EdgeFrame,
  reader: FrameReader,
  write: OwnedWriteHalf,
  offer: OwnedSemaphorePermit,
}

/// Waits for the first frame and for the turn to be offered, at most for the connect timeout.
async fn greet(stream: TcpStream, profile: EdgeProfile, offer: Arc<Semaphore>) -> io::Result<Greeted> {
  // Some systems refuse this once the peer has left. The connection goes on without it.
  stream.set_nodelay(true).unwrap_or_default();
  let (read, write) = stream.into_split();
  let mut reader = FrameReader { read, decoder: EdgeFrameDecoder::new(profile), chunk: [0; READ_BYTES] };
  timeout(connect_timeout(profile), async {
    let first = reader.next().await?;
    let offer = offer.acquire_owned().await.map_err(io::Error::other)?;
    Ok(Greeted { first, reader, write, offer })
  })
  .await?
}

impl Greeted {
  /// Moves frames until either side ends the connection.
  ///
  /// A device that ends only its sending side still gets the frames that are in the send queue.
  async fn serve(self, profile: EdgeProfile, waker: Arc<LinkWaker>) {
    let (inbound, received) = channel(INBOUND_FRAMES);
    let (queue, outbound) = OutboundQueue::new(profile);
    let queue = Arc::new(queue);
    if inbound.send(self.first).await.is_err() {
      return;
    }
    waker.tell(LinkEvent::Opened(TokioEdgeLink::new(Arc::clone(&queue), received, Arc::clone(&waker)), self.offer));
    let mut sending = pin!(send(outbound, self.write, EdgeWireCodec::new(profile), &waker));
    let device_left = select! {
      received = receive(self.reader, &inbound, &waker) =>
        received.is_err_and(|error| error.kind() == io::ErrorKind::UnexpectedEof),
      _ = &mut sending => false,
      () = inbound.closed() => false,
    };
    // New messages wait for the next connection. The link reports the end once the actor has taken
    // every frame that arrived before it.
    queue.close();
    drop((queue, inbound));
    waker.wake();
    if device_left {
      // The actor gives the link up now, so the queue ends after its last frame.
      drop(timeout(connect_timeout(profile), sending).await);
    }
  }
}

struct FrameReader {
  read: OwnedReadHalf,
  decoder: EdgeFrameDecoder,
  chunk: [u8; READ_BYTES],
}

impl FrameReader {
  async fn next(&mut self) -> io::Result<EdgeFrame> {
    loop {
      if let Some(frame) = self.decoder.next_frame().map_err(io::Error::other)? {
        return Ok(frame);
      }
      match self.read.read(&mut self.chunk).await? {
        | 0 => return Err(io::ErrorKind::UnexpectedEof.into()),
        | count => self.decoder.push(&self.chunk[..count]),
      }
    }
  }
}

async fn receive(mut reader: FrameReader, inbound: &Sender<EdgeFrame>, waker: &LinkWaker) -> io::Result<()> {
  loop {
    let frame = reader.next().await?;
    inbound.send(frame).await.map_err(io::Error::other)?;
    waker.wake();
  }
}

async fn send(
  mut outbound: UnboundedReceiver<QueuedFrame>,
  mut write: OwnedWriteHalf,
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
