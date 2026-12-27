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

//! Input of an origin that is not admitted reaches the envelope decoder and the serializer, as in
//! Pekko (`ArteryTransport.scala:961-969,981-992`). However malformed, it neither panics, nor is delivered, nor
//! makes the connection allocate more than the frame limit at once (#446).

use std::{
  alloc::{GlobalAlloc, Layout, System},
  borrow::Cow,
  cell::Cell,
  rc::Rc,
};

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::{
  compression::{CompressionMessage, InboundSampling},
  connection::{ConnectionError, InboundConnection, InboundEvent, InboundMessage, OwnControlLane},
  control::{ControlCodec, HandshakeReq, UniqueAddress},
  envelope::{EnvelopeHeader, HeaderRef},
  framing::FramingError,
  handshake::{
    ArteryAssociation, AssociationState, ControlSender, HandshakeMessage, HandshakeOutlet, HandshakeReply,
    HandshakeTransportSettings, OutboundItem, RefusedOrigin,
  },
};
use fraktor_remote_kernel_domain::{
  envelope_header::FixedHeader,
  framing::{FrameLength, FrameLimits, StreamId, TcpMagic},
};
use fraktor_remote_port::RemoteSerializerPort;
use fraktor_remote_testkit::{FakeClock, FakeTimer};

/// Records the largest request of the current thread, and the sum of them.
struct LargestRequest;

thread_local! {
  static LARGEST: Cell<usize> = const { Cell::new(0) };
  static REQUESTED: Cell<usize> = const { Cell::new(0) };
}

fn record(size: usize) {
  LARGEST.with(|largest| largest.set(largest.get().max(size)));
  REQUESTED.with(|requested| requested.set(requested.get() + size));
}

unsafe impl GlobalAlloc for LargestRequest {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    record(layout.size());
    unsafe { System.alloc(layout) }
  }

  unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
    record(layout.size());
    unsafe { System.alloc_zeroed(layout) }
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    unsafe { System.dealloc(ptr, layout) }
  }

  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    record(new_size);
    unsafe { System.realloc(ptr, layout, new_size) }
  }
}

#[global_allocator]
static ALLOCATOR: LargestRequest = LargestRequest;

const PEER: u64 = 1;

/// Decodes a payload to its length, so that it allocates nothing itself, and counts the payloads.
#[derive(Clone, Default)]
struct Length(Rc<Cell<usize>>);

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

  fn deserialize(&self, _: u32, _: &str, bytes: &[u8]) -> Option<usize> {
    self.0.set(self.0.get() + 1);
    Some(bytes.len())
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Origin {
  BeforeHandshake,
  Quarantined,
  Admitted,
}

struct Receiver {
  association: ArteryAssociation<usize, Discard, FakeTimer, FakeClock>,
  sampling: InboundSampling<FakeTimer, FakeClock>,
  inbound: InboundConnection<usize, Length>,
  decoded: Rc<Cell<usize>>,
  delivered: Vec<usize>,
  refused: Vec<(InboundMessage<usize>, u64, RefusedOrigin)>,
  refused_recipient: Option<String>,
  dropped: usize,
}

impl Receiver {
  fn new(origin: Origin, stream: StreamId) -> Self {
    let clock = FakeClock::default();
    let sampling = InboundSampling::new(FakeTimer::new(clock.clone()), clock.clone());
    let association = ArteryAssociation::new(
      UniqueAddress::new(Address::with_host_port("pekko", "local", "localhost", 2551), 2),
      Address::with_host_port("pekko", "peer", "localhost", 2552),
      HandshakeTransportSettings::DEFAULT.lane(StreamId::Ordinary),
      AssociationState::new(),
      Discard,
      FakeTimer::new(clock.clone()),
      clock,
    );
    let serializer = Length::default();
    let decoded = serializer.0.clone();
    let inbound = InboundConnection::with_default_limits(&[TcpMagic::DEFAULT], serializer);
    let mut receiver = Self {
      association,
      sampling,
      inbound,
      decoded,
      delivered: Vec::new(),
      refused: Vec::new(),
      refused_recipient: None,
      dropped: 0,
    };
    receiver.receive(&TcpMagic::DEFAULT.connection_header(stream)).expect("a valid connection header");
    if origin != Origin::BeforeHandshake {
      receiver.handshake();
    }
    if origin == Origin::Quarantined {
      receiver.association.quarantine_peer();
    }
    receiver
  }

  fn handshake(&mut self) {
    self.handshake_of(PEER);
  }

  fn handshake_of(&mut self, uid: u64) {
    let from = UniqueAddress::new(Address::with_host_port("pekko", "peer", "localhost", 2552), uid);
    let to = Address::with_host_port("pekko", "local", "localhost", 2551);
    let request = HandshakeMessage::Request(HandshakeReq::new(from, to));
    self.receive(&ControlCodec::encode(&request, uid).expect("an encodable request")).expect("well-formed framing");
    assert_eq!(self.association.state().peer_uid(), Some(uid));
  }

  fn receive(&mut self, bytes: &[u8]) -> Result<(), ConnectionError> {
    let Self { delivered, refused, refused_recipient, dropped, .. } = self;
    self.inbound.receive(bytes, &mut self.association, &mut self.sampling, OwnControlLane, |event| match event {
      | InboundEvent::Delivered { message, .. } => delivered.push(message),
      | InboundEvent::Refused { envelope, message, origin } => {
        refused.push((message, envelope.header().origin_uid, origin));
        *refused_recipient = envelope.recipient().map(str::to_owned);
      },
      | InboundEvent::Dropped(_) => *dropped += 1,
      | InboundEvent::System { .. } => panic!("no system message was sent"),
      | InboundEvent::ThisActorSystemQuarantined(event) => panic!("nothing quarantined this system: {event:?}"),
    })
  }
}

/// An envelope with every optional part: literal paths, a literal manifest, and metadata.
fn envelope(payload: &[u8]) -> Vec<u8> {
  envelope_from(PEER, payload)
}

fn envelope_from(origin_uid: u64, payload: &[u8]) -> Vec<u8> {
  let header: EnvelopeHeader = EnvelopeHeader {
    version: FixedHeader::HIGHEST_VERSION,
    actor_ref_table_version: 1,
    manifest_table_version: 1,
    origin_uid,
    serializer: 99,
    sender: Some(HeaderRef::Literal("pekko://peer/user/a".into())),
    recipient: Some(HeaderRef::Literal("pekko://local/user/b".into())),
    manifest: HeaderRef::Literal("s".into()),
    metadata: Some(vec![2, 0, 0, 4, 7, 7]),
  };
  let mut bytes = Vec::new();
  header.encode(&mut bytes).expect("an encodable header");
  bytes.extend_from_slice(payload);
  bytes
}

fn frame(envelope: &[u8]) -> Vec<u8> {
  let length = u32::try_from(envelope.len()).expect("a short envelope");
  [FrameLength::encode_header(length).as_slice(), envelope].concat()
}

/// Every truncation of a valid envelope, and every byte of it replaced by the values that turn
/// lengths, ids, and flags into their extremes.
fn malformed_envelopes() -> Vec<Vec<u8>> {
  let valid = envelope(b"payload");
  let truncated = (0..valid.len()).map(|end| valid[..end].to_vec());
  let replaced = (0..valid.len()).flat_map(|at| {
    let valid = &valid;
    [0x00, 0x01, 0x7f, 0x80, 0xff].into_iter().map(move |byte| {
      let mut envelope = valid.clone();
      envelope[at] = byte;
      envelope
    })
  });
  truncated.chain(replaced).collect()
}

/// On every stream the serializer reads the message once, whoever sent it, and the caller gets it once
/// with the UID and the check that refused it (`Handshake.scala:318-335`,
/// `InboundQuarantineCheck.scala:43-76`). A UID that the peer had before counts as known.
#[test]
fn a_message_that_is_not_admitted_is_decoded_and_handed_over_as_refused() {
  const OTHER: u64 = 9;
  for stream in [StreamId::Control, StreamId::Ordinary, StreamId::Large] {
    let restarted = |origin| {
      let mut receiver = Receiver::new(origin, stream);
      receiver.handshake_of(OTHER);
      receiver
    };
    for (case, mut receiver, uid, refused) in [
      ("before the handshake", Receiver::new(Origin::BeforeHandshake, stream), PEER, Some(RefusedOrigin::Unknown)),
      ("another UID", Receiver::new(Origin::Admitted, stream), OTHER, Some(RefusedOrigin::Unknown)),
      ("an earlier incarnation", restarted(Origin::Admitted), PEER, None),
      (
        "an earlier incarnation that was quarantined",
        restarted(Origin::Quarantined),
        PEER,
        Some(RefusedOrigin::Quarantined),
      ),
      ("the incarnation after a quarantined one", restarted(Origin::Quarantined), OTHER, None),
      ("quarantined", Receiver::new(Origin::Quarantined, stream), PEER, Some(RefusedOrigin::Quarantined)),
      (
        "another UID than the quarantined",
        Receiver::new(Origin::Quarantined, stream),
        OTHER,
        Some(RefusedOrigin::Unknown),
      ),
      ("the current peer", Receiver::new(Origin::Admitted, stream), PEER, None),
    ] {
      receiver.receive(&frame(&envelope_from(uid, b"payload"))).expect("well-formed framing");
      assert_eq!(receiver.decoded.get(), 1, "{case} on {stream:?}");
      let expected = refused.map(|origin| (InboundMessage::User(7), uid, origin));
      assert_eq!(receiver.refused, expected.into_iter().collect::<Vec<_>>(), "{case} on {stream:?}");
      let recipient = refused.map(|_| "pekko://local/user/b");
      assert_eq!(receiver.refused_recipient.as_deref(), recipient, "{case} on {stream:?}");
      assert_eq!(receiver.delivered, if refused.is_none() { vec![7] } else { vec![] }, "{case} on {stream:?}");
      assert_eq!(receiver.dropped, 0, "{case} on {stream:?}");
    }
  }
}

#[test]
fn malformed_input_of_an_origin_that_is_not_admitted_is_never_delivered() {
  for stream in [StreamId::Control, StreamId::Ordinary, StreamId::Large] {
    for origin in [Origin::BeforeHandshake, Origin::Quarantined] {
      let mut receiver = Receiver::new(origin, stream);
      for malformed in malformed_envelopes() {
        receiver.receive(&frame(&malformed)).expect("the frame itself is well formed");
        assert!(receiver.delivered.is_empty(), "{origin:?} on {stream:?}: {malformed:?} was delivered");
      }
      assert!(receiver.dropped > 0, "some of the envelopes cannot be decoded");
      receiver.handshake();
      receiver.receive(&frame(&envelope(b"payload"))).expect("the connection still reads");
      let expected = if origin == Origin::Quarantined { vec![] } else { vec![7] };
      assert_eq!(receiver.delivered, expected, "{origin:?} on {stream:?} after a handshake");
    }
  }
}

#[test]
fn a_frame_above_the_limit_fails_before_its_body_is_read() {
  for origin in [Origin::BeforeHandshake, Origin::Quarantined] {
    let mut receiver = Receiver::new(origin, StreamId::Ordinary);
    let limit = FrameLimits::DEFAULT.limit_for(StreamId::Ordinary);
    LARGEST.with(|largest| largest.set(0));
    let outcome = receiver.receive(&(limit + 1).to_le_bytes());
    let largest = LARGEST.with(Cell::get);
    assert!(matches!(outcome, Err(ConnectionError::Framing(FramingError::FrameLength(_)))), "{outcome:?}");
    assert!(largest < 1024, "{origin:?}: the declared length alone requested {largest} bytes");
    assert!(receiver.delivered.is_empty());
  }
}

#[test]
fn reading_a_frame_that_is_not_admitted_requests_no_more_than_the_limit() {
  let limit = usize::try_from(FrameLimits::DEFAULT.limit_for(StreamId::Ordinary)).expect("a limit in memory");
  let payload = vec![b'x'; limit - envelope(b"").len()];
  let largest_frame = frame(&envelope(&payload));
  let largest_request = |origin| {
    let mut receiver = Receiver::new(origin, StreamId::Ordinary);
    LARGEST.with(|largest| largest.set(0));
    for chunk in largest_frame.chunks(1024) {
      receiver.receive(chunk).expect("a frame within the limit");
    }
    let largest = LARGEST.with(Cell::get);
    let expected = if origin == Origin::Admitted { vec![payload.len()] } else { vec![] };
    assert_eq!(receiver.delivered, expected, "{origin:?}");
    assert_eq!(receiver.dropped, 0, "{origin:?}: the serializer read the payload");
    largest
  };
  let admitted = largest_request(Origin::Admitted);
  assert!(admitted <= limit, "{admitted} bytes for a limit of {limit}");
  for origin in [Origin::BeforeHandshake, Origin::Quarantined] {
    assert_eq!(largest_request(origin), admitted, "{origin:?}");
  }
}

/// `TcpFraming.scala:130-141` copies the bytes of a frame once. Here the buffer of the last frame takes
/// them, so a frame of the same size requests no memory for its bytes at all.
#[test]
fn frames_are_read_and_delivered_in_one_buffer() {
  let payload = vec![b'x'; 16 * 1024];
  let bytes = frame(&envelope(&payload));
  let mut receiver = Receiver::new(Origin::Admitted, StreamId::Ordinary);
  receiver.receive(&bytes).expect("a valid frame");

  REQUESTED.with(|requested| requested.set(0));
  for _ in 0..8 {
    receiver.receive(&bytes).expect("a valid frame");
  }
  let requested = REQUESTED.with(Cell::get);

  assert_eq!(receiver.delivered, [payload.len(); 9]);
  assert!(requested < payload.len(), "{requested} bytes for eight frames of {} bytes", bytes.len());
}
