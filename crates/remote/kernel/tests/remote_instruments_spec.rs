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

//! Port of `RemoteInstrumentsSpec.scala` (Pekko v2.0.0). Upstream draws keys and lengths at random;
//! here every key is combined with every length up to 1024.

extern crate fraktor_remote_testkit;

use fraktor_remote_kernel_domain::instrument_metadata::{InstrumentId, MetadataEntry};

const MAX_LENGTH: u32 = 1024;

fn combine_and_decompose(key: u8, length: u32) -> (u8, u32) {
  let id = InstrumentId::new(key).expect("a key");
  let word = MetadataEntry::new(id, length).expect("an entry").word();
  let entry = MetadataEntry::from_word(word).expect("the word of an entry");
  (entry.id().value(), entry.length())
}

#[test]
fn combine_and_decompose_single_key_and_length() {
  assert_eq!(combine_and_decompose(17, 812), (17, 812));
}

#[test]
fn combine_and_decompose_key_with_0_multiple_times() {
  for key in 0..=InstrumentId::MAX {
    assert_eq!(combine_and_decompose(key, 0), (key, 0));
  }
}

#[test]
fn combine_and_decompose_length_with_0_multiple_times() {
  for length in 1..=MAX_LENGTH {
    assert_eq!(combine_and_decompose(0, length), (0, length));
  }
}

#[test]
fn combine_and_decompose_key_and_length_multiple_times() {
  for key in 0..=InstrumentId::MAX {
    for length in 1..=MAX_LENGTH {
      assert_eq!(combine_and_decompose(key, length), (key, length));
    }
  }
}
