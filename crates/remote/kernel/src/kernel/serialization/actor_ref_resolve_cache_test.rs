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

use super::ActorRefResolveCache;

/// The values follow from the arithmetic of `org/apache/pekko/util/Unsafe.java:111-145` on signed 64-bit numbers.
#[test]
fn a_path_has_the_hash_of_pekko() {
  for (path, hash) in
    [("", 992666), ("a", 1241259299), ("temp", -747557147), ("pekko://sys@host:2552/user/worker#77", -757105329)]
  {
    assert_eq!(ActorRefResolveCache::hash(path), hash, "{path}");
  }
}

/// `org/apache/pekko/util/Unsafe.java:130` encodes the path as US-ASCII.
#[test]
fn a_character_outside_ascii_counts_as_a_question_mark() {
  assert_eq!(
    ActorRefResolveCache::hash("pekko://peer@host:2552/user/\u{e9}\u{3042}#7"),
    ActorRefResolveCache::hash("pekko://peer@host:2552/user/??#7")
  );
}
