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

//! Port of `remote/src/test/scala/org/apache/pekko/remote/artery/compress/CompressionTableSpec.scala`
//! (Pekko v2.0.0).

extern crate fraktor_remote_testkit;

use std::panic::catch_unwind;

use fraktor_remote_kernel::kernel::compression::{CompressionTable, UnknownCompressionId};
use fraktor_remote_kernel_domain::compression_table::TableVersion;

fn table(entries: &[(&str, u32)]) -> CompressionTable<String> {
  let version = TableVersion::new(1).expect("cyclic version");
  CompressionTable::new(17, version, entries.iter().map(|(entry, id)| ((*entry).to_owned(), *id)).collect())
}

#[test]
fn should_invert() {
  let ordered = [("0", 0), ("1", 1), ("2", 2), ("3", 3)];
  let reversed = [("3", 3), ("2", 2), ("1", 1), ("0", 0)];
  for input in [ordered, reversed] {
    let decomp = table(&input).invert();
    assert_eq!(decomp.entries(), ["0", "1", "2", "3"]);
    assert_eq!(decomp.origin_uid(), 17);
    assert_eq!(decomp.version().value(), 1);
    for (index, expected) in ["0", "1", "2", "3"].into_iter().enumerate() {
      assert_eq!(decomp.get(index as u16).map(String::as_str), Ok(expected));
    }
    assert_eq!(decomp.get(4), Err(UnknownCompressionId { index: 4, allocated: 4 }));
  }
}

#[test]
#[should_panic(expected = "should start allocating from 0")]
fn enforce_to_start_allocating_from_0th_index() {
  let _decompression = table(&[("1", 1), ("3", 3)]).invert();
}

#[test]
fn should_not_allow_having_gaps_in_compression_ids() {
  for invalid_id in [3, 1] {
    let inverted = catch_unwind(|| table(&[("0", 0), ("1", 1), ("3", invalid_id)]).invert());
    assert!(inverted.is_err(), "id {invalid_id} leaves a gap");
  }
}
