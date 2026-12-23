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

use alloc::collections::BTreeMap;
use alloc::string::String;
use alloc::vec::Vec;

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_testkit_pbt::rng::SplitMix64;

use super::ElementName;
use crate::kernel::actor::actor_path::RootActorPath;

fn element(name: &str) -> ElementName {
  ElementName::of(RootActorPath::new(Address::new("pekko", "test")).with_child(name))
}

fn assert_ordered_as_text(names: &[String]) {
  for one in names {
    for other in names {
      let (left, right) = (element(one), element(other));
      assert_eq!(left.cmp(&right), one.cmp(other), "{one:?} against {other:?}");
      assert_eq!(left == right, one == other, "{one:?} against {other:?}");
    }
  }
}

#[test]
fn names_that_begin_alike_are_ordered_as_text() {
  let names = [
    "",
    "a",
    "ab",
    "abcdefg",
    "abcdefgh",
    "abcdefgi",
    "abcdefgha",
    "abcdefghb",
    "abcdefghab",
    "abcdefgh\u{0}",
    "a\u{0}",
    "a\u{0}\u{0}",
    "a\u{0}b",
    "\u{0}",
    "\u{7f}",
    "\u{80}",
    "é",
    "éa",
    "日本語",
    "日本誌",
    "\u{10ffff}",
    "$a",
    "$b",
    "$ab",
    "$aab",
  ]
  .map(String::from);
  assert_ordered_as_text(&names);
}

#[test]
fn random_names_are_ordered_as_text() {
  // A small alphabet makes names that share their first eight bytes common.
  const ALPHABET: [char; 5] = ['\u{0}', 'a', 'b', '\u{7f}', 'é'];
  let mut rng = SplitMix64::new(102);
  let names: Vec<String> =
    (0..200).map(|_| (0..rng.next_u64() % 12).map(|_| ALPHABET[(rng.next_u64() % 5) as usize]).collect()).collect();
  assert_ordered_as_text(&names);
}

#[test]
fn a_map_finds_a_child_by_the_text_of_its_name() {
  let names = ["worker-1", "worker-10", "worker-100", "worker-2", "w", "worker"];
  let map: BTreeMap<ElementName, &str> = names.into_iter().map(|name| (element(name), name)).collect();
  for name in names {
    assert_eq!(map.get(name), Some(&name));
    assert_eq!(map.get(&element(name)), Some(&name));
  }
  assert_eq!(map.get("worker-"), None);
  assert_eq!(map.into_values().collect::<Vec<_>>(), ["w", "worker", "worker-1", "worker-10", "worker-100", "worker-2"]);
}
