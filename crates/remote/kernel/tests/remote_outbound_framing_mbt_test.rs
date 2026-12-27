// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays configured Artery framing limits against the bytes written to the transport.

extern crate fraktor_remote_testkit;

mod support {
  mod remote_mbt;

  pub(super) use remote_mbt::{call, load, mismatch};
}

use core::mem::take;
use std::borrow::Cow;

use fraktor_remote_kernel::kernel::{
  artery::artery_settings::AdvancedSettings,
  connection::OutboundConnection,
  envelope::{EnvelopeHeader, HeaderRef, OutboundEnvelope},
  handshake::{HandshakeOutlet, OutboundItem},
};
use fraktor_remote_kernel_domain::framing::{FrameLength, FrameLimits, StreamId, TcpMagic};
use fraktor_remote_port::{RemoteSerializerPort, RemoteTransportPort};
use serde::Deserialize;
use support::{call, load, mismatch};

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Write {
  Header { magic: String, lane: u8 },
  Frame(usize),
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct Connection {
  lane: u8,
  attempts: usize,
  dropped: usize,
  writes: Vec<Write>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct State {
  outbound: Connection,
}

#[derive(Default)]
struct Wire(Vec<u8>);

impl RemoteTransportPort for Wire {
  fn write(&mut self, bytes: &[u8]) {
    self.0.extend_from_slice(bytes);
  }

  fn close(&mut self) {
    panic!("a rejected user message must leave the connection open");
  }
}

impl Wire {
  fn writes(&self) -> Vec<Write> {
    let mut bytes = self.0.as_slice();
    let mut writes = Vec::new();
    if !bytes.is_empty() {
      let (magic, header) = bytes.split_at(TcpMagic::LENGTH);
      let (&lane, rest) = header.split_first().expect("connection header includes its lane");
      writes.push(Write::Header { magic: String::from_utf8(magic.to_vec()).expect("ASCII magic in fixture"), lane });
      bytes = rest;
    }
    while !bytes.is_empty() {
      let (prefix, body) = bytes.split_at(FrameLength::WIDTH);
      let length = u32::from_le_bytes(prefix.try_into().expect("length prefix")) as usize;
      let (envelope, rest) = body.split_at(length);
      let (header, offset) = EnvelopeHeader::decode(envelope).expect("complete envelope");
      assert_eq!(header.manifest, HeaderRef::Literal("s".into()));
      assert_eq!((header.serializer, header.origin_uid), (99, 11));
      assert!(envelope[offset..].iter().all(|byte| *byte == b'x'));
      writes.push(Write::Frame(length));
      bytes = rest;
    }
    writes
  }
}

struct Chunks;

impl RemoteSerializerPort<Vec<usize>> for Chunks {
  type Error = ();

  fn identifier(&self, _: &Vec<usize>) -> Result<u32, Self::Error> {
    Ok(99)
  }

  fn manifest<'a>(&'a self, _: &'a Vec<usize>) -> Result<Cow<'a, str>, Self::Error> {
    Ok(Cow::Borrowed("s"))
  }

  fn serialize(&self, chunks: &Vec<usize>, write: &mut dyn FnMut(&[u8])) -> Result<(), ()> {
    for size in chunks {
      write(&vec![b'x'; *size]);
    }
    Ok(())
  }

  fn deserialize(&self, _: u32, _: &str, _: &[u8]) -> Option<Vec<usize>> {
    None
  }
}

struct Harness {
  connection: OutboundConnection<Vec<usize>, Wire, Chunks>,
  lane: StreamId,
  attempts: usize,
  chunks: Vec<usize>,
}

impl Harness {
  fn new(lane: StreamId) -> Self {
    Self {
      connection: OutboundConnection::with_limits(
        Wire::default(),
        Chunks,
        AdvancedSettings::from_tcp_magic_strings(&["TEST", "PEKK"]).expect("valid magics").tcp_magic(),
        lane,
        11,
        FrameLimits::new(37, 39),
      ),
      lane,
      attempts: 0,
      chunks: Vec::new(),
    }
  }

  fn apply(&mut self, action: &str) -> State {
    let (name, args) = call(action);
    match name {
      | "init" => *self = Self::new(StreamId::Ordinary),
      | "openLane" => *self = Self::new(StreamId::from_byte(args[0].parse().unwrap()).expect("configured lane")),
      | "push" | "pushWith" => {
        // 28 fixed bytes, three literal length fields and the single-byte manifest.
        let payload = args[0].parse::<usize>().expect("envelope size") - 35;
        self.connection.push(OutboundItem::User(OutboundEnvelope::new(vec![1; payload])));
        self.attempts += 1;
      },
      | "beginChunks" => self.chunks.clear(),
      | "appendChunk" | "appendWith" => self.chunks.push(args[0].parse().expect("chunk length")),
      | "finishChunks" => {
        self.connection.push(OutboundItem::User(OutboundEnvelope::new(take(&mut self.chunks))));
        self.attempts += 1;
      },
      | other => panic!("unexpected Quint action {other}"),
    }
    State {
      outbound: Connection {
        lane: self.lane.to_byte(),
        attempts: self.attempts,
        dropped: self.connection.dropped_messages(),
        writes: self.connection.transport().writes(),
      },
    }
  }
}

#[test]
fn outbound_limits_replay() {
  for (run, rows) in load::<State>(include_str!("remote_outbound_framing_traces.json")) {
    let mut harness = Harness::new(StreamId::Ordinary);
    assert_eq!(mismatch(&rows, |action| harness.apply(action)), None, "{run}");
  }
}

#[test]
fn outbound_limits_reject_mutants() {
  let traces = load::<State>(include_str!("remote_outbound_framing_wrong_magic_traces.json"));
  let mut harness = Harness::new(StreamId::Ordinary);
  let diff = mismatch(&traces["bugWriteWrongMagicTest"], |action| harness.apply(action)).expect("wrong header magic");
  assert_eq!((diff.step, diff.action.as_str()), (1, "pushWith(35, true, 1)"));
  assert_eq!(diff.actual.outbound.writes, vec![Write::Header { magic: "TEST".into(), lane: 2 }, Write::Frame(35)]);
  assert_eq!(diff.expected.outbound.writes, vec![Write::Header { magic: "PEKK".into(), lane: 2 }, Write::Frame(35)]);

  let traces = load::<State>(include_str!("remote_outbound_framing_write_oversize_traces.json"));
  let mut harness = Harness::new(StreamId::Ordinary);
  let diff = mismatch(&traces["bugWriteOversizeFrameTest"], |action| harness.apply(action)).expect("oversize write");
  assert_eq!((diff.step, diff.action.as_str()), (1, "pushWith(38, false, 0)"));
  assert_eq!((diff.actual.outbound.dropped, diff.actual.outbound.writes), (1, vec![]));
  assert_eq!(
    (diff.expected.outbound.dropped, diff.expected.outbound.writes),
    (0, vec![Write::Header { magic: "TEST".into(), lane: 2 }, Write::Frame(38)])
  );

  let traces = load::<State>(include_str!("remote_outbound_framing_revive_rejected_traces.json"));
  let mut harness = Harness::new(StreamId::Ordinary);
  let diff = mismatch(&traces["bugReviveRejectedChunkTest"], |action| harness.apply(action)).expect("revived envelope");
  assert_eq!((diff.step, diff.action.as_str()), (4, "finishChunks"));
  assert_eq!((diff.actual.outbound.dropped, diff.actual.outbound.writes), (1, vec![]));
  assert_eq!(
    (diff.expected.outbound.dropped, diff.expected.outbound.writes),
    (0, vec![Write::Header { magic: "TEST".into(), lane: 2 }, Write::Frame(35)])
  );
}
