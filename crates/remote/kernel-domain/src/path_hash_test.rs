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
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use super::PathHash;

fn hash(path: &str) -> i32 {
  path.chars().map(u32::from).fold(PathHash::EMPTY, PathHash::with).value()
}

/// The values follow from the arithmetic of `Unsafe.java:111-145` on signed 64-bit numbers.
#[test]
fn a_path_has_the_hash_of_pekko() {
  for (path, expected) in
    [("", 992666), ("a", 1241259299), ("temp", -747557147), ("pekko://sys@host:2552/user/worker#77", -757105329)]
  {
    assert_eq!(hash(path), expected, "{path}");
  }
}

#[test]
fn only_the_characters_of_ascii_are_told_apart() {
  assert_ne!(hash("\u{7f}"), hash("?"));
  for character in ["\u{80}", "\u{e9}", "\u{ff}", "\u{100}", "\u{3042}", "\u{10ffff}"] {
    assert_eq!(hash(character), hash("?"), "{character:?}");
  }
}
