// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Who may acquire a lease, and whose release frees it.

use fraktor_coordination::lease::{can_acquire, holds_lease};

#[test]
fn an_owner_acquires_a_free_lease_and_its_own() {
  assert!(can_acquire(None, "owner1"));
  assert!(can_acquire(Some("owner1"), "owner1"));
  assert!(!can_acquire(Some("owner2"), "owner1"));
}

#[test]
fn only_the_holder_holds_the_lease() {
  assert!(!holds_lease(None, "owner1"));
  assert!(holds_lease(Some("owner1"), "owner1"));
  assert!(!holds_lease(Some("owner2"), "owner1"));
}

#[test]
fn owner_names_are_compared_as_a_whole() {
  for (holder, owner) in [("", "owner1"), ("owner1", ""), ("owner", "owner1"), ("Owner1", "owner1")] {
    assert!(!can_acquire(Some(holder), owner), "{holder:?} and {owner:?} are two owners");
    assert!(!holds_lease(Some(holder), owner), "{holder:?} and {owner:?} are two owners");
  }
  assert!(can_acquire(Some(""), "") && holds_lease(Some(""), ""));
}
