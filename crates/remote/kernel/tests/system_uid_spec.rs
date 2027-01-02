// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `remote/src/test/scala/org/apache/pekko/remote/artery/SystemUidSpec.scala`
//! (Pekko v2.0.0) onto `SystemUid`.

extern crate fraktor_remote_testkit;

use fraktor_actor_domain::actor::Address;
use fraktor_remote_kernel::kernel::{artery::SystemUid, control::UniqueAddress};

#[test]
fn be_the_uid_of_the_transport_local_address() {
  let uid = SystemUid::resolve(None, "127.0.0.1", 25520, 1_700_000_000_000, 1_700_000_000_001, 42_000);
  let local_address =
    UniqueAddress::new(Address::with_host_port("pekko", "SystemUidSpec", "127.0.0.1", 25520), uid.value());
  let bind_address =
    UniqueAddress::new(Address::with_host_port("pekko", "SystemUidSpec", "0.0.0.0", 25520), uid.value());

  assert_eq!(uid.value(), local_address.uid());
  assert_eq!(uid.value(), bind_address.uid());
  assert_eq!(uid.long_address_uid(true), uid.value());
}

#[test]
fn be_stable() {
  let a = SystemUid::resolve(None, "127.0.0.1", 25520, 1_700_000_000_000, 1_700_000_000_001, 42_000);
  let b = SystemUid::resolve(None, "127.0.0.1", 25520, 1_700_000_000_000, 1_700_000_000_001, 42_000);
  assert_eq!(
    (a, a.long_address_uid(true), a.long_address_uid(false)),
    (b, b.long_address_uid(true), b.long_address_uid(false))
  );
}

#[test]
fn be_different_for_different_systems() {
  for offset in 0..16_u16 {
    let uid_a = SystemUid::resolve(None, "127.0.0.1", 25520 + offset, 1_700_000_000_000, 1_700_000_000_001, 42_000);
    let uid_b = SystemUid::resolve(None, "127.0.0.1", 25521 + offset, 1_700_000_000_000, 1_700_000_000_002, 43_000);
    let local = SystemUid::local(1_700_000_000_000, 1_700_000_000_001, 42_000 + u64::from(offset));
    assert_ne!(uid_a.value(), uid_b.value());
    assert_ne!(uid_a, local);
    assert_eq!(SystemUid::from_raw(uid_a.value()), uid_a);
    assert_eq!(SystemUid::resolve(Some(4711), "127.0.0.1", 25520 + offset, 0, 0, 0).value(), 4711);
    assert_eq!(uid_a.long_address_uid(true), uid_a.value());
    assert_eq!(uid_a.long_address_uid(false), (uid_a.value() as i32 as i64) as u64);
  }
}

#[test]
fn use_the_test_only_uid_when_defined() {
  let uid = SystemUid::resolve(Some(4711), "127.0.0.1", 25520, 1_700_000_000_000, 1_700_000_000_001, 42_000);
  assert_eq!(uid.value(), 4711);
  assert_eq!(uid.long_address_uid(true), 4711);
}

#[test]
fn be_stable_without_remoting() {
  let a = SystemUid::local(1_700_000_000_000, 1_700_000_000_001, 99_000);
  let b = SystemUid::local(1_700_000_000_000, 1_700_000_000_001, 99_000);
  assert_eq!(a, b);
}
