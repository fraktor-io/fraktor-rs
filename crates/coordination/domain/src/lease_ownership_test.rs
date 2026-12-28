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

use super::{can_acquire, holds_lease};
use crate::lease_holder::LeaseHolder;

#[test]
fn only_another_owner_keeps_an_owner_from_acquiring() {
  assert!(can_acquire(LeaseHolder::Vacant));
  assert!(can_acquire(LeaseHolder::SameOwner));
  assert!(!can_acquire(LeaseHolder::OtherOwner));
}

#[test]
fn only_the_owner_itself_holds_its_lease() {
  assert!(!holds_lease(LeaseHolder::Vacant));
  assert!(holds_lease(LeaseHolder::SameOwner));
  assert!(!holds_lease(LeaseHolder::OtherOwner));
}
