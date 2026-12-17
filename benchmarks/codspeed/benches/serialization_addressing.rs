// SPDX-License-Identifier: Apache-2.0

use std::{hint::black_box, sync::Arc, time::Duration};

use codspeed_criterion_compat::{criterion_group, criterion_main, Criterion, Throughput};
use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{actor_path::ActorPath, actor_system::ActorSystem},
  bytes::byte_string::ByteString,
  message::Message,
  serialization::{SerializationExtension, Serializers},
};

const RAW_PATH: &str = "pekko://CodspeedSystem@127.0.0.1:25520/user/workers/worker-42#123456789";
const CHUNK_SIZE: usize = 64;
const CHUNK_COUNT: usize = 4;
const PAYLOAD_LEN: usize = 128;
const WAIT: Duration = Duration::from_secs(30);

fn actor_path_parse_format(c: &mut Criterion) {
  let mut group = c.benchmark_group("serialization_addressing");
  group.throughput(Throughput::Elements(1));
  group.bench_function("actor_path_parse_format", |b| {
    b.iter(|| {
      let path = ActorPath::from_string(black_box(RAW_PATH)).expect("valid actor path");
      let formatted = path.to_serialization_format();
      assert_eq!(path.name(), "worker-42", "parsed leaf name matches");
      assert_eq!(formatted, RAW_PATH, "formatted path matches input");
    });
  });
  group.finish();
}

fn byte_string_chunks(c: &mut Criterion) {
  let chunks: Vec<Arc<[u8]>> = (0..CHUNK_COUNT)
    .map(|index| {
      let base = (index as u8 + 1) * 0x10;
      let bytes: Vec<u8> = (0..CHUNK_SIZE).map(|offset| base.wrapping_add(offset as u8)).collect();
      Arc::from(bytes)
    })
    .collect();
  let expected_len = 96 + 128;
  let expected_first = Some(0x10_u8);
  let expected_last = Some(0x40_u8.wrapping_add(47));

  let mut group = c.benchmark_group("serialization_addressing");
  group.throughput(Throughput::Bytes((CHUNK_SIZE * CHUNK_COUNT) as u64));
  group.bench_function("byte_string_chunks", |b| {
    b.iter(|| {
      let mut combined = ByteString::empty();
      for chunk in &chunks {
        combined = combined.concat(&ByteString::from_shared(black_box(chunk.clone())));
      }
      let (left, right) = combined.split_at(96);
      let sliced = right.slice(16, 144);
      let compacted = left.concat(&sliced).compact();
      assert_eq!(compacted.len(), expected_len, "compacted length matches");
      assert_eq!(compacted.get(0), expected_first, "leading byte matches");
      assert_eq!(compacted.get(expected_len - 1), expected_last, "trailing byte matches");
    });
  });
  group.finish();
}

fn serialization_encode_decode(c: &mut Criterion) {
  let mut system = ActorSystem::new("CodspeedSerialization", Arc::new(ChannelBoundary::new()));
  let serialization = system.extension(&SerializationExtension).expect("serialization extension loaded");
  let raw: Vec<u8> = (0..PAYLOAD_LEN).map(|i| (i as u8).wrapping_mul(3).wrapping_add(7)).collect();
  let payload = ByteString::from_array(&raw, 0, raw.len());
  let message = Message::new(payload.clone());

  let mut group = c.benchmark_group("serialization_addressing");
  group.throughput(Throughput::Bytes(PAYLOAD_LEN as u64));
  group.bench_function("serialization_encode_decode", |b| {
    b.iter(|| {
      let serializer = serialization.find_serializer_for(black_box(&message)).expect("byte string serializer");
      let manifest = Serializers::manifest_for(serializer.as_ref(), &message, serialization.types()).expect("manifest");
      let encoded = serializer.to_binary(&message).expect("serialize byte string");
      let decoded =
        serialization.deserialize(black_box(&encoded), serializer.identifier(), &manifest).expect("deserialize bytes");
      let round_tripped = decoded.downcast_ref::<ByteString>().expect("decoded byte string");
      assert_eq!(round_tripped, &payload, "serialized payload survives round trip");
    });
  });
  group.finish();
  system.terminate_and_run().await_result(WAIT).expect("serialization system terminates");
}

criterion_group!(benches, actor_path_parse_format, byte_string_chunks, serialization_encode_decode);
criterion_main!(benches);
