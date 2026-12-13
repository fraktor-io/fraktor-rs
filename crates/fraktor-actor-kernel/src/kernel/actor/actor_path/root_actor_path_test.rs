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

//! Unit tests for the name check of [`RootActorPath`](super::RootActorPath).

use super::RootActorPath;
use fraktor_actor_kernel_domain::actor::Address;

fn address() -> Address {
  Address::new("pekko", "mysys")
}

#[test]
fn accepts_a_multi_byte_first_character() {
  for name in ["あ", "あb", "/あ", "😀b", "/", ""] {
    assert_eq!(RootActorPath::with_name(address(), name).name(), name);
  }
}

#[test]
#[should_panic(expected = "it is a path separator and is not legal in ActorPath names: [あ/b]")]
fn rejects_a_path_separator_after_a_multi_byte_first_character() {
  RootActorPath::with_name(address(), "あ/b");
}

#[test]
#[should_panic(expected = "requirement failed: # is a fragment separator and is not legal in ActorPath names: [あ#]")]
fn rejects_a_fragment_separator() {
  RootActorPath::with_name(address(), "あ#");
}
