// SPDX-License-Identifier: Apache-2.0

//! Byte format of frames, which `specs/interface/edge_frame_stream_contract.qnt` leaves out.

use fraktor_edge_kernel::wire::{EdgeFrameDecoder, EdgeWireCodec};
use fraktor_edge_kernel_domain::EdgeProfile;
use fraktor_edge_port::{
  frame::{EdgeFrame, EdgeFrameKind},
  EdgeCodecPort, EdgeLinkError,
};

const CODEC: EdgeWireCodec = EdgeWireCodec::new(EdgeProfile::constrained());
const KINDS: [(u8, EdgeFrameKind); 7] = [
  (1, EdgeFrameKind::Handshake),
  (2, EdgeFrameKind::HandshakeAck),
  (3, EdgeFrameKind::HandshakeReject),
  (4, EdgeFrameKind::Data),
  (5, EdgeFrameKind::CreditGrant),
  (6, EdgeFrameKind::Ping),
  (7, EdgeFrameKind::Pong),
];

fn encoded(frame: &EdgeFrame) -> Vec<u8> {
  let mut bytes = Vec::new();
  CODEC.encode(frame, &mut bytes).expect("a frame within the limit");
  bytes
}

/// Other implementations of the protocol depend on these bytes.
#[test]
fn every_kind_has_its_published_bytes() {
  for (tag, kind) in KINDS {
    let frame = EdgeFrame::new(0x0102_0304, kind, vec![0xaa, 0xbb]);
    let bytes = [tag, 1, 2, 3, 4, 0, 2, 0xaa, 0xbb];
    assert_eq!(encoded(&frame), bytes);
    assert_eq!(CODEC.decode(&bytes), Ok(frame));
  }
}

#[test]
fn every_other_kind_byte_is_malformed() {
  for tag in (0..=u8::MAX).filter(|tag| !(1..=7).contains(tag)) {
    assert_eq!(CODEC.decode(&[tag, 0, 0, 0, 1, 0, 0]), Err(EdgeLinkError::MalformedFrame), "kind byte {tag}");
  }
}

#[test]
fn encoding_appends_and_refuses_an_oversized_payload_without_writing() {
  let largest = EdgeFrame::new(1, EdgeFrameKind::Data, vec![7; 2048]);
  assert_eq!(CODEC.decode(&encoded(&largest)), Ok(largest));

  let mut out = vec![9];
  for size in [2049, usize::from(u16::MAX) + 1] {
    let oversized = EdgeFrame::new(1, EdgeFrameKind::Data, vec![7; size]);
    assert_eq!(CODEC.encode(&oversized, &mut out), Err(EdgeLinkError::FrameTooLarge));
    assert_eq!(out, [9]);
  }
  CODEC.encode(&EdgeFrame::new(2, EdgeFrameKind::Ping, Vec::new()), &mut out).expect("an empty ping");
  assert_eq!(out, [9, 6, 0, 0, 0, 2, 0, 0]);
}

#[test]
fn decoding_needs_the_bytes_of_exactly_one_frame() {
  let bytes = encoded(&EdgeFrame::new(1, EdgeFrameKind::Data, vec![1, 2, 3]));
  for end in 0..bytes.len() {
    assert_eq!(CODEC.decode(&bytes[..end]), Err(EdgeLinkError::MalformedFrame), "cut off after {end} bytes");
  }
  assert_eq!(CODEC.decode(&[&bytes[..], &[0]].concat()), Err(EdgeLinkError::MalformedFrame), "a byte too many");
  assert_eq!(CODEC.decode(&[4, 0, 0, 0, 1, 0x08, 0x01]), Err(EdgeLinkError::FrameTooLarge));
}

#[test]
fn a_stream_keeps_the_payload_bytes_of_every_frame() {
  let frames: Vec<_> = (0..5u8).map(|n| EdgeFrame::new(n.into(), EdgeFrameKind::Data, vec![n; n.into()])).collect();
  let stream: Vec<u8> = frames.iter().flat_map(encoded).collect();
  for piece in 1..=stream.len() {
    let mut decoder = EdgeFrameDecoder::new(EdgeProfile::constrained());
    let mut decoded = Vec::new();
    for bytes in stream.chunks(piece) {
      decoder.push(bytes);
      while let Some(frame) = decoder.next_frame().expect("valid frames") {
        decoded.push(frame);
      }
    }
    assert_eq!(decoded, frames, "pieces of {piece} bytes");
  }
}
