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

use core::ptr;
use std::sync::Barrier;
use std::thread;

use super::WasmManifest;
use crate::kernel::actor::extension::LibraryExtension;

const CONTEXTS: usize = 4;

static ENTRIES: [LibraryExtension; 16] = [const { LibraryExtension::registered_by_library(|_| Ok(())) }; 16];

#[test]
fn contexts_that_collect_the_same_entries_at_once_collect_each_once() {
  for _ in 0..200 {
    let manifest = WasmManifest::new();
    let start = Barrier::new(CONTEXTS);
    thread::scope(|scope| {
      for _ in 0..CONTEXTS {
        scope.spawn(|| {
          start.wait();
          ENTRIES.iter().for_each(|entry| manifest.collect(entry));
        });
      }
    });

    let collected = manifest.collected();
    assert_eq!(collected.len(), ENTRIES.len());
    assert!(ENTRIES.iter().zip(collected).all(|(entry, seen)| ptr::eq(entry, seen)), "each context collects in order");
  }
}

#[test]
#[should_panic(expected = "multiple Wasm library manifests")]
fn a_second_declaration_must_be_the_same_list() {
  static NONE: [&LibraryExtension; 0] = [];
  static ONE: [&LibraryExtension; 1] = [&ENTRIES[0]];
  let manifest = WasmManifest::new();
  manifest.expect_entries(&ONE);
  manifest.expect_entries(&ONE);
  assert!(manifest.expected().is_some_and(|expected| ptr::eq(expected, &ONE)));

  manifest.expect_entries(&NONE);
}
