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

//! Replay of `specs/interface/remote_envelope_buffer_pool_contract.qnt` on the real
//! [`EnvelopeBufferPool`], and on an [`OutboundConnection`] that shares it (#2803).
//!
//! The allocator of this test binary counts the buffers that are allocated and freed, so the replay
//! sees what the pool keeps without asking the pool.

extern crate fraktor_remote_testkit;

mod support {
  mod quint_replay;

  pub(super) use quint_replay::{drive, is_cache_mode, replay_cached, Picks, Replayed};
}

use std::{
  alloc::{GlobalAlloc, Layout, System},
  borrow::Cow,
  cell::Cell,
};

use fraktor_actor_kernel::kernel::sync::Arc;
use fraktor_remote_kernel::kernel::{
  connection::{ControlConnection, OutboundConnection},
  envelope::{EnvelopeBuffer, EnvelopeBufferPool, OutboundEnvelope},
  handshake::{HandshakeOutlet, OutboundItem},
};
use fraktor_remote_kernel_domain::framing::{FrameLength, FrameLimits, StreamId, TcpMagic};
use fraktor_remote_port::{RemoteSerializerPort, RemoteTransportPort};
use quint_connect::runner::{run_test, Config, RunConfig};
use serde_json::{json, Value};
use support::{drive, is_cache_mode, replay_cached, Picks, Replayed};

/// `MAXIMUM_BUFFERS` of the spec.
const MAXIMUM_BUFFERS: usize = 2;
const PAYLOAD: usize = 40_009;
/// The size of a buffer: no other request of the measured calls has it.
const BUFFER: usize = PAYLOAD + FrameLength::WIDTH;

thread_local! {
  static ALLOCATED: Cell<usize> = const { Cell::new(0) };
  static FREED: Cell<usize> = const { Cell::new(0) };
}

struct CountsBuffers;

// SAFETY: every request goes to `System` unchanged. The counters are `const`-initialized thread locals
// without a destructor, so counting does not allocate.
unsafe impl GlobalAlloc for CountsBuffers {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    if layout.size() == BUFFER {
      ALLOCATED.set(ALLOCATED.get() + 1);
    }
    // SAFETY: the caller keeps the contract of `alloc`.
    unsafe { System.alloc(layout) }
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    if layout.size() == BUFFER || layout.size() == BUFFER * 2 {
      FREED.set(FREED.get() + 1);
    }
    // SAFETY: the caller keeps the contract of `dealloc`.
    unsafe { System.dealloc(ptr, layout) }
  }

  // An overfilled buffer moves to twice its size here and back when it is released: it stays one buffer.
  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    // SAFETY: the caller keeps the contract of `realloc`.
    unsafe { System.realloc(ptr, layout, new_size) }
  }
}

#[global_allocator]
static ALLOCATOR: CountsBuffers = CountsBuffers;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Text {
  Good,
  Bad,
}

struct FailsOnBad;

impl RemoteSerializerPort<Text> for FailsOnBad {
  type Error = ();

  fn identifier(&self, _: &Text) -> Result<u32, Self::Error> {
    Ok(99)
  }

  fn manifest<'a>(&'a self, _: &'a Text) -> Result<Cow<'a, str>, Self::Error> {
    Ok(Cow::Borrowed("t"))
  }

  fn serialize(&self, message: &Text, write: &mut dyn FnMut(&[u8])) -> Result<(), ()> {
    write(b"text");
    if *message == Text::Bad {
      Err(())
    } else {
      Ok(())
    }
  }

  fn deserialize(&self, _: u32, _: &str, _: &[u8]) -> Option<Text> {
    None
  }
}

/// Counts the frames; the first write of a connection is its header.
#[derive(Default)]
struct Wire {
  writes: usize,
}

impl RemoteTransportPort for Wire {
  fn write(&mut self, _: &[u8]) {
    self.writes += 1;
  }

  fn close(&mut self) {}
}

type Lane = OutboundConnection<Text, Wire, FailsOnBad>;

fn lane(pool: &Arc<EnvelopeBufferPool>) -> Lane {
  OutboundConnection::new(Wire::default(), FailsOnBad, TcpMagic::DEFAULT, StreamId::Ordinary, 7)
    .with_buffer_pool(Arc::clone(pool))
}

struct Harness {
  pool: Arc<EnvelopeBufferPool>,
  connection: Lane,
  held: Vec<EnvelopeBuffer>,
  allocated_before: usize,
  freed_before: usize,
}

impl Harness {
  fn new() -> Self {
    let pool = Arc::new(EnvelopeBufferPool::new(PAYLOAD, MAXIMUM_BUFFERS));
    let connection = lane(&pool);
    Self { pool, connection, held: Vec::new(), allocated_before: ALLOCATED.get(), freed_before: FREED.get() }
  }

  fn find(&self, wanted: impl Fn(&EnvelopeBuffer) -> bool) -> usize {
    self.held.iter().position(wanted).expect("the spec holds such a buffer")
  }

  fn release(&mut self, wanted: impl Fn(&EnvelopeBuffer) -> bool) {
    let buffer = self.held.remove(self.find(wanted));
    self.pool.release(buffer);
  }

  fn count(&self, wanted: impl Fn(&EnvelopeBuffer) -> bool) -> usize {
    self.held.iter().filter(|buffer| wanted(buffer)).count()
  }
}

fn is_empty(buffer: &EnvelopeBuffer) -> bool {
  buffer.bytes().is_empty()
}

fn is_filled(buffer: &EnvelopeBuffer) -> bool {
  !is_empty(buffer)
}

impl Replayed for Harness {
  fn apply(&mut self, action: &str, picks: &Picks<'_>) {
    match action {
      | init if init.starts_with("init") => {
        *self = Self::new();
        // The buffers of the walk before are freed by the assignment, not by this walk.
        self.freed_before = FREED.get();
      },
      | "acquire" => self.held.push(self.pool.acquire()),
      | "fill" => {
        let written = if picks.get("fails") { BUFFER + 1 } else { BUFFER };
        let index = self.find(is_empty);
        self.held[index].bytes_mut().resize(written, b'x');
      },
      | "releaseEmpty" => self.release(is_empty),
      | "releaseFilled" => self.release(is_filled),
      | "abandon" => drop(self.held.remove(self.find(is_filled))),
      | "send" => {
        let text = if picks.get("fails") { Text::Bad } else { Text::Good };
        self.connection.push(OutboundItem::User(OutboundEnvelope::new(text)));
      },
      | other => panic!("the driver does not know the action `{other}`"),
    }
  }

  fn observe(&self) -> Value {
    let allocated = ALLOCATED.get() - self.allocated_before;
    let freed = FREED.get() - self.freed_before;
    json!({ "s": {
      "idle": allocated - freed - self.held.len(),
      "empty": self.count(is_empty),
      "filled": self.count(is_filled),
      "allocated": allocated,
      "freed": freed,
      "sent": self.connection.transport().writes.saturating_sub(1),
      "dropped": self.connection.dropped_messages(),
    } })
  }
}

fn config(init: &str) -> Config<RunConfig> {
  Config {
    test_name: format!("remote_envelope_buffer_pool {init}"),
    gen_config: RunConfig {
      spec: "specs/interface/remote_envelope_buffer_pool_contract.qnt".into(),
      main: None,
      init: Some(init.to_owned()),
      step: Some("step".to_owned()),
      max_samples: Some(200),
      max_steps: Some(25),
      seed: "0x2803".to_owned(),
    },
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_envelope_buffer_pool_matches_quint_spec() {
  let expected = ["abandon", "acquire", "fill", "init", "releaseEmpty", "releaseFilled", "send"];
  let (driver, log) = drive("init", Harness::new());
  let outcome = if is_cache_mode() {
    replay_cached(driver, "remote_envelope_buffer_pool_contract/init")
  } else {
    run_test(driver, config("init"))
  };
  assert_eq!(log.assert_followed(outcome), expected.map(str::to_owned).into());
}

/// Every walk below breaks one rule. The replay must stop at an action the rule is about, and only on
/// what it governs.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_envelope_buffer_pool_rejects_each_mutant() {
  let releases = ["releaseEmpty", "releaseFilled"];
  for (init, actions, governed) in [
    ("initKeepsContents", ["acquire"].as_slice(), ["s.empty", "s.filled"].as_slice()),
    ("initIgnoresTheMaximum", &releases, &["s.idle", "s.freed"]),
    ("initPoolsTheAbandoned", &["abandon"], &["s.idle", "s.freed"]),
    ("initLosesTheBufferOfAFailure", &["send"], &["s.idle", "s.freed"]),
  ] {
    let (driver, log) = drive(init, Harness::new());
    let entry_id = format!("remote_envelope_buffer_pool_contract/{init}");
    let outcome = if is_cache_mode() { replay_cached(driver, &entry_id) } else { run_test(driver, config(init)) };
    log.assert_rejected(outcome, actions, governed);
  }
}

#[test]
fn connections_that_share_a_pool_reuse_one_buffer() {
  let allocated_before = ALLOCATED.get();
  let pool = Arc::new(EnvelopeBufferPool::new(PAYLOAD, MAXIMUM_BUFFERS));
  let mut ordinary = lane(&pool);
  let mut control: ControlConnection<Text, Wire, FailsOnBad> =
    ControlConnection::new(Wire::default(), FailsOnBad, TcpMagic::DEFAULT, 7).with_buffer_pool(Arc::clone(&pool));
  for text in [Text::Good, Text::Bad, Text::Good] {
    ordinary.push(OutboundItem::User(OutboundEnvelope::new(text)));
    control.push(OutboundItem::User(OutboundEnvelope::new(text)));
  }
  assert_eq!(ALLOCATED.get() - allocated_before, 1);
  assert_eq!((ordinary.transport().writes, ordinary.dropped_messages()), (3, 1));
  assert_eq!((control.connection().transport().writes, control.connection().dropped_messages()), (3, 1));
}

/// `DirectMemorySpec.scala:73,80`: more messages than a pool has buffers, on both pools.
#[test]
fn each_default_pool_reuses_as_many_buffers_as_pekko_keeps() {
  let limits = FrameLimits::new(PAYLOAD as u32, PAYLOAD as u32);
  for (stream, maximum) in [(StreamId::Ordinary, 128), (StreamId::Control, 128), (StreamId::Large, 32)] {
    let pool = EnvelopeBufferPool::for_stream(stream, limits);
    let (allocated_before, freed_before) = (ALLOCATED.get(), FREED.get());
    for _ in 0..3 {
      let held: Vec<EnvelopeBuffer> = (0..maximum).map(|_| pool.acquire()).collect();
      held.into_iter().for_each(|buffer| pool.release(buffer));
    }
    assert_eq!((ALLOCATED.get() - allocated_before, FREED.get() - freed_before), (maximum, 0));
    let held: Vec<EnvelopeBuffer> = (0..=maximum).map(|_| pool.acquire()).collect();
    held.into_iter().for_each(|buffer| pool.release(buffer));
    assert_eq!((ALLOCATED.get() - allocated_before, FREED.get() - freed_before), (maximum + 1, 1));
  }
}

/// Connections of a transport run on several threads and share one pool.
#[test]
fn a_pool_is_shared_between_threads() {
  fn shared<T: Send + Sync>() {}
  fn moved<T: Send>() {}
  shared::<EnvelopeBufferPool>();
  moved::<Lane>();
}
