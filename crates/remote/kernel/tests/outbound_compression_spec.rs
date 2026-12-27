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

//! Port of `remote/src/test/scala/org/apache/pekko/remote/artery/compress/OutboundCompressionSpec.scala`
//! (Pekko v2.0.0); actor references are their serialized paths.

extern crate fraktor_remote_testkit;

use std::sync::Arc;

use fraktor_remote_kernel::kernel::compression::CompressionTable;
use fraktor_remote_kernel_domain::compression_table::TableVersion;

fn path(name: &str) -> Arc<str> {
  format!("pekko://OutboundCompressionSpec/{name}").into()
}

#[test]
fn not_compress_unknown_actor_ref() {
  let table = CompressionTable::<Arc<str>>::empty(0);
  assert_eq!(table.compress(&path("alice")), None);
}

#[test]
fn compress_previously_registered_actor_ref() {
  let version = TableVersion::new(1).expect("cyclic version");
  let table = CompressionTable::new(17, version, vec![(path("deadLetters"), 0), (path("alice"), 1)]);
  assert_eq!(table.compress(&path("alice")), Some(1));
  assert_eq!(table.compress(&path("bob")), None);
  let mut dictionary = table.dictionary().to_vec();
  dictionary.push((path("bob"), 2));
  let table2 = CompressionTable::new(table.origin_uid(), table.version(), dictionary);
  assert_eq!(table2.compress(&path("alice")), Some(1));
  assert_eq!(table2.compress(&path("bob")), Some(2));
}
