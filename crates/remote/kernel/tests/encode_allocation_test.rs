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

//! What the encoders of envelope headers and system messages allocate (#3165). `EnvelopeBufferPool.scala:423-466`
//! writes a header in place, and `SystemMessageSerializer.scala:35-98` builds one byte array for a message.

extern crate fraktor_remote_testkit;

use std::{
  alloc::{GlobalAlloc, Layout, System},
  cell::Cell,
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError, Actor, ActorContext, Props},
  dispatch::SystemMessage,
  message::Message,
  serialization::SerializationExtension,
};
use fraktor_remote_kernel::kernel::{
  control::ProtoWriter,
  envelope::{EnvelopeError, EnvelopeHeader, HeaderRef},
};
use support::start_system;

mod support {
  mod serializing_system;

  pub(super) use serializing_system::start_system;
}

/// Counts the requests of the current thread.
struct Counting;

thread_local! {
  static REQUESTS: Cell<usize> = const { Cell::new(0) };
}

fn record() {
  REQUESTS.with(|requests| requests.set(requests.get() + 1));
}

unsafe impl GlobalAlloc for Counting {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    record();
    unsafe { System.alloc(layout) }
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    unsafe { System.dealloc(ptr, layout) }
  }

  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    record();
    unsafe { System.realloc(ptr, layout, new_size) }
  }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

fn requests_of<T>(run: impl FnOnce() -> T) -> (T, usize) {
  let before = REQUESTS.with(Cell::get);
  let result = run();
  (result, REQUESTS.with(Cell::get) - before)
}

fn header() -> EnvelopeHeader {
  EnvelopeHeader {
    version: 0,
    actor_ref_table_version: 1,
    manifest_table_version: 2,
    origin_uid: 0x0807_0605_0403_0201,
    serializer: 17,
    sender: None,
    recipient: Some(HeaderRef::Literal("pekko://b/user/b".into())),
    manifest: HeaderRef::Literal("m".into()),
    metadata: Some(vec![9, 8, 7]),
  }
}

/// The bytes that `HeaderBuilder` and `writeLiteral` put into the buffer (`EnvelopeBufferPool.scala:33-62,423-466,547-560`).
fn header_bytes() -> Vec<u8> {
  let mut bytes = vec![0, 1, 1, 2, 1, 2, 3, 4, 5, 6, 7, 8, 17, 0, 0, 0];
  // The metadata takes the bytes 28 to 34, and each literal has its length in front.
  for tag in [35_u32, 37, 55] {
    bytes.extend_from_slice(&tag.to_le_bytes());
  }
  bytes.extend_from_slice(&[3, 0, 0, 0, 9, 8, 7]);
  for literal in ["", "pekko://b/user/b", "m"] {
    bytes.extend_from_slice(&(literal.len() as u16).to_le_bytes());
    bytes.extend_from_slice(literal.as_bytes());
  }
  bytes
}

#[test]
fn a_header_is_written_in_place() {
  let header = header();
  let mut pooled = Vec::with_capacity(1024);
  pooled.extend_from_slice(b"frame");
  let (written, requests) = requests_of(|| header.encode(&mut pooled));
  assert_eq!((written, requests), (Ok(()), 0), "a pooled buffer has room for the header");
  assert_eq!(pooled, [b"frame", header_bytes().as_slice()].concat());

  let mut fresh = Vec::new();
  let (written, requests) = requests_of(|| header.encode(&mut fresh));
  assert_eq!((written, requests), (Ok(()), 1), "a new buffer is requested once");
  assert_eq!(fresh, header_bytes());
}

#[test]
fn a_refused_literal_leaves_the_buffer_as_it_was() {
  for text in ["x".repeat(65_536), String::from("\u{e4}")] {
    let refused = EnvelopeHeader { manifest: HeaderRef::Literal(text.into()), ..header() };
    let mut out = b"before".to_vec();
    assert_eq!(refused.encode(&mut out), Err(EnvelopeError::InvalidLiteral));
    assert_eq!(out, b"before");
  }
}

struct Idle;

impl Actor for Idle {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

fn copied(write: impl FnOnce(&mut ProtoWriter)) -> Vec<u8> {
  let mut writer = ProtoWriter::new();
  write(&mut writer);
  writer.finish()
}

/// `SystemMessageSerializer.scala:62-68`: the watch data and its two references are three nested messages.
#[test]
fn a_watch_is_written_into_one_buffer() {
  let mut system = start_system();
  let serialization = system.extension(&SerializationExtension).expect("the serialization extension");
  let watchee = system.actor_of(Props::new(|| Idle));
  let watcher = system.actor_of_named(Props::new(|| Idle), &"w".repeat(200)).expect("a free name");
  let bytes_of = |message: &Message| {
    let serializer = serialization.find_serializer_for(message).expect("a bound serializer");
    let (bytes, requests) = requests_of(|| serializer.to_binary(message));
    (bytes.expect("serialized bytes"), requests)
  };

  let (reference, for_references) = {
    let path = |actor: &ActorRef| bytes_of(&Message::new(actor.clone()));
    let ((watchee, first), (watcher, second)) = (path(&watchee), path(&watcher));
    ([watchee, watcher], first + second)
  };
  let watch = SystemMessage::Watch { watchee, watcher };
  let (bytes, requests) = bytes_of(&Message::new(watch));

  let data = copied(|data| {
    data.bytes::<1>(&reference[0]);
    data.bytes::<2>(&reference[1]);
  });
  let expected = copied(|message| {
    message.varint::<1>(6);
    message.bytes::<2>(&data);
  });
  assert_eq!(bytes, expected);
  // The paths are texts of their own. All the messages around them share a buffer that only grows.
  assert!(requests <= for_references + 2, "{requests} requests, of which the two references take {for_references}");
  system.terminate();
}
