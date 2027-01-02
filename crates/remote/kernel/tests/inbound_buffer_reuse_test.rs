// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! What becomes of the buffer of an inbound frame (#438, #3165).
//!
//! A TCP frame of Pekko never uses the `EnvelopeBufferPool`: `TcpFraming.scala:134-140` wraps the bytes of
//! each frame in a heap buffer, and the pool takes back direct buffers only (`EnvelopeBufferPool.scala:51-54`),
//! so the release of the deserializer (`Codecs.scala:706-710`) leaves the buffer to the garbage collector.
//! Only the Aeron source reads into buffers of the pool (`aeron/AeronSource.scala:71`).
//!
//! An [`InboundConnection`] has no pool either. It reads the next frame into the buffer of the last one, so
//! it holds at most one, and frees it when the connection ends.

use std::{
  alloc::{GlobalAlloc, Layout, System},
  borrow::Cow,
  cell::Cell,
  panic::{catch_unwind, AssertUnwindSafe},
};

use fraktor_actor_domain::actor::Address;
use fraktor_remote_domain::{
  envelope_header::FixedHeader,
  framing::{FrameLength, FrameLimits, StreamId, TcpMagic},
};
use fraktor_remote_kernel::kernel::{
  compression::{CompressionMessage, InboundSampling},
  connection::{ConnectionError, InboundConnection, InboundEvent, OwnControlLane},
  control::{ControlCodec, HandshakeReq, UniqueAddress},
  envelope::{EnvelopeHeader, HeaderRef},
  framing::{ChunkOutcome, FramingError, FramingPhase, TcpFramingDecoder},
  handshake::{
    ArteryAssociation, AssociationState, ControlSender, HandshakeMessage, HandshakeOutlet, HandshakeReply,
    HandshakeTransportSettings, OutboundItem,
  },
};
use fraktor_remote_port::RemoteSerializerPort;
use fraktor_remote_testkit::{FakeClock, FakeTimer};

/// Only the frames of these tests request so much memory at once.
const FRAME_SIZED: usize = 32 * 1024;
const PEER: u64 = 1;
const STRANGER: u64 = 9;
/// The payload that the serializer refuses starts with this byte.
const UNREADABLE: u8 = b'!';

thread_local! {
  static ALLOCATED: Cell<usize> = const { Cell::new(0) };
  static FREED: Cell<usize> = const { Cell::new(0) };
}

/// Counts the frame-sized buffers of the current thread.
struct CountsFrameBuffers;

// SAFETY: every request goes to `System` unchanged. The counters are `const`-initialized thread locals
// without a destructor, so counting does not allocate.
unsafe impl GlobalAlloc for CountsFrameBuffers {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    if layout.size() >= FRAME_SIZED {
      ALLOCATED.set(ALLOCATED.get() + 1);
    }
    // SAFETY: the caller keeps the contract of `alloc`.
    unsafe { System.alloc(layout) }
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    if layout.size() >= FRAME_SIZED {
      FREED.set(FREED.get() + 1);
    }
    // SAFETY: the caller keeps the contract of `dealloc`.
    unsafe { System.dealloc(ptr, layout) }
  }

  // A buffer that grows is a new one of its new size.
  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    if layout.size() >= FRAME_SIZED {
      FREED.set(FREED.get() + 1);
    }
    if new_size >= FRAME_SIZED {
      ALLOCATED.set(ALLOCATED.get() + 1);
    }
    // SAFETY: the caller keeps the contract of `realloc`.
    unsafe { System.realloc(ptr, layout, new_size) }
  }
}

#[global_allocator]
static ALLOCATOR: CountsFrameBuffers = CountsFrameBuffers;

/// The buffers that were allocated since the start, and those of them that still live.
struct Buffers {
  allocated: usize,
  freed: usize,
}

impl Buffers {
  fn start() -> Self {
    Self { allocated: ALLOCATED.get(), freed: FREED.get() }
  }

  fn allocated(&self) -> usize {
    ALLOCATED.get() - self.allocated
  }

  fn live(&self) -> usize {
    self.allocated() - (FREED.get() - self.freed)
  }
}

/// Decodes a payload to its length, so that it allocates nothing itself.
struct Length;

impl RemoteSerializerPort<usize> for Length {
  type Error = ();

  fn identifier(&self, _: &usize) -> Result<u32, Self::Error> {
    Ok(99)
  }

  fn manifest<'a>(&'a self, _: &'a usize) -> Result<Cow<'a, str>, Self::Error> {
    Ok(Cow::Borrowed("s"))
  }

  fn serialize(&self, _: &usize, _: &mut dyn FnMut(&[u8])) -> Result<(), ()> {
    Ok(())
  }

  fn deserialize(&self, _: u32, _: &str, bytes: &[u8]) -> Result<usize, ()> {
    (bytes.first() != Some(&UNREADABLE)).then_some(bytes.len()).ok_or(())
  }
}

struct Discard;

impl HandshakeOutlet<usize> for Discard {
  fn push(&mut self, _: OutboundItem<usize>) {}
}

impl ControlSender for Discard {
  fn send_control(&mut self, _: HandshakeReply) {}

  fn send_compression(&mut self, _: &CompressionMessage) {}
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Seen {
  delivered: usize,
  refused: usize,
  dropped: usize,
}

struct Receiver {
  association: ArteryAssociation<usize, Discard, FakeTimer, FakeClock>,
  sampling: InboundSampling<FakeTimer, FakeClock>,
  inbound: InboundConnection<usize, Length>,
  seen: Seen,
}

impl Receiver {
  /// A connection of `stream` whose peer has completed the handshake.
  fn new(stream: StreamId) -> Self {
    let clock = FakeClock::default();
    let local = Address::with_host_port("pekko", "local", "localhost", 2551);
    let peer = Address::with_host_port("pekko", "peer", "localhost", 2552);
    let mut receiver = Self {
      association: ArteryAssociation::new(
        UniqueAddress::new(local.clone(), 2),
        peer.clone(),
        HandshakeTransportSettings::DEFAULT.lane(StreamId::Ordinary),
        AssociationState::new(),
        Discard,
        FakeTimer::new(clock.clone()),
        clock.clone(),
      ),
      sampling: InboundSampling::new(FakeTimer::new(clock.clone()), clock),
      inbound: InboundConnection::with_default_limits(&[TcpMagic::DEFAULT], Length),
      seen: Seen::default(),
    };
    receiver.receive(&TcpMagic::DEFAULT.connection_header(stream)).expect("a valid connection header");
    let request = HandshakeMessage::Request(HandshakeReq::new(UniqueAddress::new(peer, PEER), local));
    receiver.receive(&ControlCodec::encode(&request, PEER).expect("an encodable request")).expect("a valid frame");
    assert_eq!(receiver.association.state().peer_uid(), Some(PEER));
    receiver
  }

  fn receive(&mut self, bytes: &[u8]) -> Result<(), ConnectionError> {
    let seen = &mut self.seen;
    self.inbound.receive(bytes, &mut self.association, &mut self.sampling, OwnControlLane, |event| match event {
      | InboundEvent::Delivered { .. } => seen.delivered += 1,
      | InboundEvent::Refused { .. } => seen.refused += 1,
      | InboundEvent::Dropped(_) => seen.dropped += 1,
      | InboundEvent::System { .. } | InboundEvent::ThisActorSystemQuarantined(_) => panic!("only user messages"),
    })
  }

  fn receive_whole(&mut self, frame: &[u8]) {
    self.receive(frame).expect("a well-formed frame");
  }
}

/// A frame of a user message whose envelope has `size` bytes.
fn frame(size: usize, origin_uid: u64, first: u8) -> Vec<u8> {
  let header: EnvelopeHeader = EnvelopeHeader {
    version: FixedHeader::HIGHEST_VERSION,
    actor_ref_table_version: 0,
    manifest_table_version: 0,
    origin_uid,
    serializer: 99,
    sender: None,
    recipient: Some(HeaderRef::Literal("pekko://local/user/b".into())),
    manifest: HeaderRef::Literal("s".into()),
    metadata: None,
  };
  let mut envelope = Vec::new();
  header.encode(&mut envelope).expect("an encodable header");
  envelope.push(first);
  envelope.resize(size, b'x');
  let length = u32::try_from(size).expect("a frame length");
  [FrameLength::encode_header(length).as_slice(), &envelope].concat()
}

fn message(size: usize) -> Vec<u8> {
  frame(size, PEER, b'x')
}

/// The streams with a pool of their own in Pekko, and a frame size of each. An ordinary frame could not
/// have the size of the large one.
fn streams() -> [(StreamId, usize); 2] {
  let large = 2 * FrameLimits::DEFAULT.limit_for(StreamId::Ordinary) as usize;
  [(StreamId::Ordinary, 2 * FRAME_SIZED), (StreamId::Large, large)]
}

/// As many messages as `DirectMemorySpec.scala:73,80` sends with the default pools: twice their size.
#[test]
fn more_frames_than_a_pool_has_buffers_use_one_buffer() {
  for ((stream, size), count) in streams().into_iter().zip([2 * 128, 2 * 32]) {
    let mut receiver = Receiver::new(stream);
    let (longest, shorter) = (message(size), message(size - 1));
    let buffers = Buffers::start();
    for _ in 0..count / 2 {
      receiver.receive_whole(&longest);
      receiver.receive_whole(&shorter);
    }
    assert_eq!(receiver.seen, Seen { delivered: count, ..Seen::default() }, "{stream:?}");
    assert_eq!((buffers.allocated(), buffers.live()), (1, 1), "{stream:?}");
  }
}

#[test]
fn the_next_frame_uses_the_buffer_of_a_refused_or_undecodable_message() {
  for (stream, size) in streams() {
    let refused = Seen { refused: 1, ..Seen::default() };
    let dropped = Seen { dropped: 1, ..Seen::default() };
    for (case, first, quarantined, expected) in [
      ("unknown origin", frame(size, STRANGER, b'x'), false, refused),
      ("quarantined origin", message(size), true, refused),
      ("payload error", frame(size, PEER, UNREADABLE), false, dropped),
    ] {
      let mut receiver = Receiver::new(stream);
      if quarantined {
        receiver.association.quarantine_peer();
      }
      let next = message(size);
      let buffers = Buffers::start();
      receiver.receive_whole(&first);
      assert_eq!(receiver.seen, expected, "{case} on {stream:?}");
      assert_eq!((buffers.allocated(), buffers.live()), (1, 1), "{case} on {stream:?}");
      receiver.receive_whole(&next);
      assert_eq!((buffers.allocated(), buffers.live()), (1, 1), "{case} on {stream:?}, next frame");
    }
  }
}

#[test]
fn a_malformed_header_frees_the_buffer_and_the_connection_reads_on() {
  for (stream, size) in streams() {
    let mut receiver = Receiver::new(stream);
    let good = message(size);
    let mut malformed = good.clone();
    malformed[FrameLength::WIDTH] = FixedHeader::HIGHEST_VERSION + 1;
    let buffers = Buffers::start();
    receiver.receive_whole(&malformed);
    assert_eq!(receiver.seen, Seen { dropped: 1, ..Seen::default() }, "{stream:?}");
    assert_eq!((buffers.allocated(), buffers.live()), (1, 0), "{stream:?}");
    receiver.receive_whole(&good);
    receiver.receive_whole(&good);
    assert_eq!(receiver.seen, Seen { delivered: 2, dropped: 1, ..Seen::default() }, "{stream:?}");
    assert_eq!((buffers.allocated(), buffers.live()), (2, 1), "{stream:?}");
  }
}

#[test]
fn a_framing_error_frees_the_buffer() {
  for (stream, size) in streams() {
    let mut receiver = Receiver::new(stream);
    let good = message(size);
    let buffers = Buffers::start();
    receiver.receive_whole(&good);
    assert_eq!(buffers.live(), 1, "{stream:?}");
    let outcome = receiver.receive(&(-1_i32).to_le_bytes());
    assert!(matches!(outcome, Err(ConnectionError::Framing(FramingError::FrameLength(_)))), "{outcome:?}");
    assert_eq!((buffers.allocated(), buffers.live()), (1, 0), "{stream:?}");
  }
}

#[test]
fn the_end_of_input_frees_the_buffer() {
  for (stream, size) in streams() {
    let good = message(size);
    for (case, input, expected) in [
      ("behind a frame", good.as_slice(), Ok(())),
      ("inside a frame", &good[..good.len() - 1], Err(ConnectionError::Framing(FramingError::Truncated))),
    ] {
      let mut receiver = Receiver::new(stream);
      let buffers = Buffers::start();
      receiver.receive_whole(input);
      assert_eq!(buffers.live(), 1, "{case} on {stream:?}");
      assert_eq!(receiver.inbound.end_of_input(), expected, "{case} on {stream:?}");
      assert_eq!((buffers.allocated(), buffers.live()), (1, 0), "{case} on {stream:?}");
    }
  }
}

/// A transport cancels a connection by dropping it, also when its reader unwinds out of a frame.
#[test]
fn a_dropped_connection_frees_the_buffer() {
  for (stream, size) in streams() {
    let good = message(size);
    for (case, input) in [("behind a frame", good.as_slice()), ("inside a frame", &good[..good.len() - 1])] {
      let mut receiver = Receiver::new(stream);
      let buffers = Buffers::start();
      receiver.receive_whole(input);
      assert_eq!(buffers.live(), 1, "{case} on {stream:?}");
      drop(receiver);
      assert_eq!((buffers.allocated(), buffers.live()), (1, 0), "{case} on {stream:?}");
    }

    let mut receiver = Receiver::new(stream);
    let buffers = Buffers::start();
    let Receiver { association, sampling, inbound, .. } = &mut receiver;
    let unwound = catch_unwind(AssertUnwindSafe(|| {
      inbound.receive(&good, association, sampling, OwnControlLane, |_| panic!("the reader fails"))
    }));
    assert!(unwound.is_err(), "{stream:?}");
    assert_eq!(buffers.live(), 1, "the envelope still has the buffer on {stream:?}");
    drop(receiver);
    assert_eq!((buffers.allocated(), buffers.live()), (1, 0), "unwound reader on {stream:?}");
  }
}

#[test]
fn a_cancelled_framing_stage_frees_the_buffer() {
  for (stream, size) in streams() {
    let good = message(size);
    let partial = &good[..good.len() - 1];
    for (phase, input) in [(FramingPhase::Body, partial), (FramingPhase::Ready, good.as_slice())] {
      let mut framing = TcpFramingDecoder::new(&[TcpMagic::DEFAULT], FrameLimits::DEFAULT);
      framing.offer(&TcpMagic::DEFAULT.connection_header(stream)).expect("a valid connection header");
      let buffers = Buffers::start();
      assert_eq!(framing.offer(input), Ok(ChunkOutcome::Accepted));
      assert_eq!((framing.phase(), buffers.live()), (phase, 1), "{stream:?}");
      framing.cancel();
      assert_eq!((framing.phase(), buffers.live()), (FramingPhase::Closed, 0), "{phase:?} on {stream:?}");
    }
  }
}
