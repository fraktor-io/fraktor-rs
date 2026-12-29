// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use super::ManifestMismatch;

#[test]
fn no_message_until_two_related_versions_differ() {
  let versions = [("a", 1), ("b", 1), ("c", 2)];
  for dependencies in [&[][..], &["missing"], &["a"], &["a", "b", "a"]] {
    assert!(ManifestMismatch::check(dependencies, &versions).is_none());
  }
  assert!(ManifestMismatch::<&str, u32>::check(&["a"], &[]).is_none());
}

#[test]
fn ties_at_the_maximum_preserve_the_first_version_and_skip_every_tied_artifact() {
  let ranks = [0, 3, 2, 3, 4];
  let versions = [("b", &ranks[0]), ("z", &ranks[1]), ("a", &ranks[2]), ("y", &ranks[3]), ("x", &ranks[4])];
  let mismatch = ManifestMismatch::check(&["a", "b", "y", "z"], &versions).expect("different versions");
  assert!(core::ptr::eq(mismatch.highest, versions[1].1));
  assert_eq!(mismatch.updates, ["b", "a"]);
  assert_eq!(mismatch.related, versions[..4]);
}
