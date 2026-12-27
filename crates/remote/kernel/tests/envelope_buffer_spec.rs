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

//! Port of `remote/src/test/scala/org/apache/pekko/remote/artery/EnvelopeBufferSpec.scala`
//! (Pekko v2.0.0) onto `EnvelopeHeader`.

extern crate fraktor_remote_testkit;

use std::sync::Arc;

use fraktor_remote_kernel::kernel::{
  compression::CompressionTable,
  envelope::{EnvelopeHeader, HeaderRef},
};
use fraktor_remote_kernel_domain::{compression_table::TableVersion, envelope_header::FixedHeader};

const ORIGIN_UID: u64 = 17;
const VERSION: u8 = FixedHeader::HIGHEST_VERSION;

fn path(name: &str) -> Arc<str> {
  format!("pekko://EnvelopeBufferSpec/{name}").into()
}

fn version(value: u8) -> TableVersion {
  TableVersion::new(value).expect("cyclic version")
}

/// `TestCompressor`: the outbound ActorRef table version 28 and class-manifest table version 35.
struct TestCompressor {
  actor_refs: CompressionTable<Arc<str>>,
  manifests: CompressionTable<Arc<str>>,
}

impl TestCompressor {
  fn new() -> Self {
    let refs = ["compressable0", "compressable1", "reallylongcompressablestring"];
    Self {
      actor_refs: CompressionTable::new(ORIGIN_UID, version(28), refs.iter().map(|name| path(name)).zip(0..).collect()),
      manifests: CompressionTable::new(ORIGIN_UID, version(35), vec![("manifest0".into(), 0), ("manifest1".into(), 1)]),
    }
  }

  fn reference(table: &CompressionTable<Arc<str>>, value: &str) -> HeaderRef {
    table
      .compress(value)
      .map_or_else(|| HeaderRef::Literal(value.into()), |id| HeaderRef::Compressed(u16::try_from(id).expect("id")))
  }

  /// `HeaderBuilder` with the outbound tables set.
  fn header(&self, uid: u64, serializer: u32, sender: &str, recipient: &str, manifest: &str) -> EnvelopeHeader {
    EnvelopeHeader {
      version: VERSION,
      actor_ref_table_version: self.actor_refs.version().value(),
      manifest_table_version: self.manifests.version().value(),
      origin_uid: uid,
      serializer,
      sender: Some(Self::reference(&self.actor_refs, &path(sender))),
      recipient: Some(Self::reference(&self.actor_refs, &path(recipient))),
      manifest: Self::reference(&self.manifests, manifest),
      metadata: None,
    }
  }

  /// The decompressed value of an inbound reference.
  fn resolve(table: &CompressionTable<Arc<str>>, reference: &HeaderRef) -> Arc<str> {
    match reference {
      | HeaderRef::Literal(text) => text.clone(),
      | HeaderRef::Compressed(index) => table.clone().invert().get(*index).cloned().expect("known compressed id"),
    }
  }
}

fn write(header: &EnvelopeHeader) -> Vec<u8> {
  let mut buffer = Vec::new();
  header.encode(&mut buffer).expect("encodable header");
  buffer
}

#[test]
fn be_able_to_encode_and_decode_headers_with_compressed_literals() {
  let compressor = TestCompressor::new();
  let buffer = write(&compressor.header(42, 4, "compressable0", "compressable1", "manifest1"));
  assert_eq!(buffer.len(), FixedHeader::WIDTH, "fully compressed header");
  let (decoded, _) = EnvelopeHeader::decode(&buffer).expect("decodable header");
  assert_eq!((decoded.version, decoded.origin_uid, decoded.serializer), (VERSION, 42, 4));
  assert_eq!((decoded.actor_ref_table_version, decoded.manifest_table_version), (28, 35));
  assert!(matches!(decoded.sender, Some(HeaderRef::Compressed(_))));
  assert_eq!(
    TestCompressor::resolve(&compressor.actor_refs, decoded.sender.as_ref().expect("a reference")),
    path("compressable0")
  );
  assert!(matches!(decoded.recipient, Some(HeaderRef::Compressed(_))));
  assert_eq!(
    TestCompressor::resolve(&compressor.actor_refs, decoded.recipient.as_ref().expect("a reference")),
    path("compressable1")
  );
  assert_eq!(TestCompressor::resolve(&compressor.manifests, &decoded.manifest).as_ref(), "manifest1");
}

#[test]
fn be_able_to_encode_and_decode_headers_with_uncompressed_literals() {
  let compressor = TestCompressor::new();
  let buffer = write(&compressor.header(42, 4, "uncompressable0", "uncompressable11", "uncompressable3333"));
  let expected_header_length = FixedHeader::WIDTH
    + 2
    + path("uncompressable0").len()
    + 2
    + path("uncompressable11").len()
    + 2
    + "uncompressable3333".len();
  assert_eq!(buffer.len(), expected_header_length);
  let (decoded, _) = EnvelopeHeader::decode(&buffer).expect("decodable header");
  assert_eq!((decoded.version, decoded.origin_uid, decoded.serializer), (VERSION, 42, 4));
  assert_eq!(decoded.sender, Some(HeaderRef::Literal(path("uncompressable0"))));
  assert_eq!(decoded.recipient, Some(HeaderRef::Literal(path("uncompressable11"))));
  assert_eq!(decoded.manifest, HeaderRef::Literal("uncompressable3333".into()));
}

#[test]
fn be_able_to_encode_and_decode_headers_with_mixed_literals() {
  let compressor = TestCompressor::new();
  let buffer = write(&compressor.header(42, 4, "reallylongcompressablestring", "uncompressable1", "manifest1"));
  assert_eq!(buffer.len(), FixedHeader::WIDTH + 2 + path("uncompressable1").len());
  let (decoded, _) = EnvelopeHeader::decode(&buffer).expect("decodable header");
  assert_eq!((decoded.version, decoded.origin_uid, decoded.serializer), (VERSION, 42, 4));
  assert!(matches!(decoded.sender, Some(HeaderRef::Compressed(_))));
  assert_eq!(
    TestCompressor::resolve(&compressor.actor_refs, decoded.sender.as_ref().expect("a reference")),
    path("reallylongcompressablestring")
  );
  assert_eq!(decoded.recipient, Some(HeaderRef::Literal(path("uncompressable1"))));
  assert_eq!(TestCompressor::resolve(&compressor.manifests, &decoded.manifest).as_ref(), "manifest1");

  let min_uid = i64::MIN as u64;
  let serializer = -1_i32 as u32;
  let buffer = write(&compressor.header(
    min_uid,
    serializer,
    "uncompressable0",
    "reallylongcompressablestring",
    "longlonglongliteralmanifest",
  ));
  assert_eq!(
    buffer.len(),
    FixedHeader::WIDTH + 2 + path("uncompressable0").len() + 2 + "longlonglongliteralmanifest".len()
  );
  let (decoded, _) = EnvelopeHeader::decode(&buffer).expect("decodable header");
  assert_eq!((decoded.version, decoded.origin_uid as i64, decoded.serializer as i32), (VERSION, i64::MIN, -1));
  assert_eq!(decoded.sender, Some(HeaderRef::Literal(path("uncompressable0"))));
  assert!(matches!(decoded.recipient, Some(HeaderRef::Compressed(_))));
  assert_eq!(
    TestCompressor::resolve(&compressor.actor_refs, decoded.recipient.as_ref().expect("a reference")),
    path("reallylongcompressablestring")
  );
  assert_eq!(decoded.manifest, HeaderRef::Literal("longlonglongliteralmanifest".into()));
}

#[test]
fn be_able_to_encode_and_decode_headers_with_mixed_literals_and_payload() {
  let compressor = TestCompressor::new();
  for (metadata, payload) in [(None, b"Hello Artery!".as_slice()), (Some(vec![0, 255]), b"\0\xff".as_slice())] {
    let mut header = compressor.header(42, 4, "reallylongcompressablestring", "uncompressable1", "manifest1");
    header.metadata = metadata;
    let mut buffer = write(&header);
    let expected_payload_offset = buffer.len();
    buffer.extend_from_slice(payload);
    let (decoded, offset) = EnvelopeHeader::decode(&buffer).expect("decodable header");
    assert_eq!(decoded, header);
    assert_eq!((decoded.version, decoded.origin_uid, decoded.serializer), (VERSION, 42, 4));
    assert_eq!(offset, expected_payload_offset);
    assert_eq!(
      TestCompressor::resolve(&compressor.actor_refs, decoded.sender.as_ref().expect("a reference")),
      path("reallylongcompressablestring")
    );
    assert_eq!(decoded.recipient, Some(HeaderRef::Literal(path("uncompressable1"))));
    assert_eq!(TestCompressor::resolve(&compressor.manifests, &decoded.manifest).as_ref(), "manifest1");
    assert_eq!(&buffer[offset..], payload);
  }
}

#[test]
fn produce_an_identical_copy() {
  let compressor = TestCompressor::new();
  let buffer = write(&compressor.header(42, 4, "uncompressable0", "uncompressable11", "uncompressable3333"));
  let copy = buffer.clone();
  assert_eq!(copy, buffer);
  assert_ne!(copy.as_ptr(), buffer.as_ptr());
  assert_eq!(EnvelopeHeader::decode(&copy), EnvelopeHeader::decode(&buffer));
}

#[test]
fn decoded_literals_share_storage_and_preserve_signed_bytes() {
  let mut bytes = write(&TestCompressor::new().header(42, 4, "compressable0", "compressable1", "abc"));
  for (wire, expected) in
    [(*b"abc", "abc"), ([0x80, b'x', 0xff], "\u{ff80}x\u{ffff}"), ([0xc3, 0xa9, b'x'], "\u{ffc3}\u{ffa9}x")]
  {
    let start = bytes.len() - wire.len();
    bytes[start..].copy_from_slice(&wire);
    let (decoded, offset) = EnvelopeHeader::decode(&bytes).expect("literal manifest");
    assert_eq!(offset, bytes.len());
    let HeaderRef::Literal(text) = &decoded.manifest else { panic!("expected a literal") };
    let HeaderRef::Literal(copy) = decoded.clone().manifest else { panic!("expected a literal") };
    assert!(Arc::ptr_eq(text, &copy));
    assert_eq!(text.as_ref(), expected);
  }
}
