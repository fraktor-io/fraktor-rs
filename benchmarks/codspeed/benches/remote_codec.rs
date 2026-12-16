// SPDX-License-Identifier: Apache-2.0

use std::hint::black_box;

use codspeed_criterion_compat::{criterion_group, criterion_main, Criterion, Throughput};
use fraktor_remote_kernel::kernel::{
  envelope::{EnvelopeDecoder, EnvelopeHeader, HeaderRef},
  framing::{ChunkOutcome, TcpFramingDecoder},
};
use fraktor_remote_kernel_domain::{
  envelope_header::FixedHeader,
  framing::{FrameLength, FrameLimits, StreamId, TcpMagic},
};
use fraktor_remote_port::FrameSinkPort;

const FRAMES: usize = 32;
const PAYLOAD: [u8; 64] = [0x5A; 64];
const ACCEPTED: [TcpMagic; 1] = [TcpMagic::DEFAULT];

fn connection_bytes() -> Vec<u8> {
  let mut bytes = TcpMagic::DEFAULT.connection_header(StreamId::Ordinary).to_vec();
  for _ in 0..FRAMES {
    bytes.extend_from_slice(&FrameLength::encode_header(PAYLOAD.len() as u32));
    bytes.extend_from_slice(&PAYLOAD);
  }
  bytes
}

#[derive(Default)]
struct CountingSink {
  frames:        usize,
  payload_bytes: usize,
}

impl FrameSinkPort for CountingSink {
  fn on_frame(&mut self, _stream_id: u8, frame: &[u8]) {
    self.frames += 1;
    self.payload_bytes += frame.len();
  }
}

fn tcp_framing(c: &mut Criterion) {
  let bytes = connection_bytes();
  let mut group = c.benchmark_group("remote_codec");
  group.throughput(Throughput::Elements(FRAMES as u64));
  group.bench_function("tcp_framing_decode_32", |b| {
    b.iter(|| {
      let mut decoder = TcpFramingDecoder::new(&ACCEPTED, FrameLimits::DEFAULT);
      let mut sink = CountingSink::default();
      while decoder.offer(black_box(&bytes)).expect("valid connection bytes") == ChunkOutcome::Deferred {
        decoder.drain_to(&mut sink).expect("frames drained");
      }
      decoder.end_of_input().expect("input ends between frames");
      decoder.drain_to(&mut sink).expect("frames drained");
      assert_eq!((sink.frames, sink.payload_bytes), (FRAMES, FRAMES * PAYLOAD.len()), "every frame decoded");
    });
  });
  group.finish();
}

fn envelope_round_trip(c: &mut Criterion) {
  let header = EnvelopeHeader {
    version:                 FixedHeader::HIGHEST_VERSION,
    actor_ref_table_version: 0,
    manifest_table_version:  0,
    origin_uid:              0x0123_4567_89AB_CDEF,
    serializer:              4,
    sender:                  Some(HeaderRef::Compressed(7)),
    recipient:               Some(HeaderRef::Literal("fraktor://Bench@127.0.0.1:25520/user/recipient".to_owned())),
    manifest:                HeaderRef::Literal("bench.Message".to_owned()),
    metadata:                None,
  };
  let mut decoder = EnvelopeDecoder::new();
  let mut buffer = Vec::with_capacity(256);
  c.bench_function("remote_codec/envelope_encode_decode", |b| {
    b.iter(|| {
      buffer.clear();
      black_box(&header).encode(&mut buffer).expect("encodable header");
      buffer.extend_from_slice(&PAYLOAD);
      decoder.acquire(std::mem::take(&mut buffer)).expect("decoder is idle");
      let envelope = decoder.decode().expect("well-formed envelope");
      assert_eq!(envelope.header(), &header, "header survives the round trip");
      assert_eq!(envelope.payload(), &PAYLOAD, "payload survives the round trip");
      buffer = decoder.finish_delivery().expect("buffer returns to the pool");
    });
  });
}

criterion_group!(benches, tcp_framing, envelope_round_trip);
criterion_main!(benches);
