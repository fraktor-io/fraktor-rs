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

use super::*;

use alloc::{format, string::ToString, sync::Arc};
use core::cmp::Ordering;
use core::hash::{Hash, Hasher};

use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_path::RootActorPath;
use fraktor_actor_kernel_domain::actor::Address;

use crate::kernel::sync::Weak;
use core::time::Duration;
struct SilentBoundary;

impl ShardBoundary for SilentBoundary {
  fn post(&self, _envelope: Envelope) {}

  fn poll(&self) -> Option<Envelope> {
    None
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    None
  }

  fn has_pending(&self) -> bool {
    false
  }

  fn close(&self) {}
}

fn reference(id: u64, generation: u32, name: &str) -> ActorRef {
  let root = RootActorPath::new(Address::new("pekko", "RefSpec"));
  let path = ActorPath::from_root(root).with_child(name);
  ActorRef::new(id, generation, path, Arc::new(SilentBoundary))
}

#[test]
fn a_clone_still_shares_the_delivery_handle() {
  let original = reference(7, 0, "child");
  let cloned = original.clone();
  assert!(original.shares_endpoint_with(&cloned), "a clone posts through the same handle");
  assert!(cloned.shares_endpoint_with(&original), "a clone posts through the same handle both ways");
  assert_eq!(cloned.path(), original.path(), "a clone carries the same path");
  assert!(cloned == original, "a clone carries the same identity");
}

#[test]
fn references_with_different_identities_never_compare_equal() {
  let first = reference(1, 0, "a");
  let second = reference(2, 0, "b");
  assert_ne!(first, second, "references with different identifiers must not be equal even with the same generation");
}

#[test]
fn equal_references_of_different_paths_still_compare_equal() {
  // Equality uses the identifier and generation only; the path is carried but
  // never decides a match. A colliding reference therefore has to keep the
  // old path and boundary behaviour on top of that identity, not replace it.
  let first = reference(1, 0, "a");
  let second = reference(1, 0, "b");
  assert!(first == second, "different paths do not change the identity");
  assert_ne!(first.path(), second.path(), "the paths still differ even though the identities match");
}

#[test]
fn display_omits_the_uid_when_it_is_undefined() {
  let original = reference(3, 0, "child");
  assert_eq!(original.to_string(), format!("Actor[{}]", original.path()), "an undefined uid leaves the path alone");
}

#[test]
fn display_appends_a_positive_uid() {
  let original = reference(3, 0, "child").with_uid(42);
  assert_eq!(original.to_string(), format!("Actor[{}#42]", original.path()), "a set uid is appended after the path");
}

#[test]
fn display_keeps_the_sign_of_a_negative_uid() {
  let original = reference(3, 0, "child").with_uid(-42);
  assert_eq!(
    original.to_string(),
    format!("Actor[{}#-42]", original.path()),
    "the uid is a signed 32-bit number, so a negative one keeps its sign"
  );
}

#[cfg(feature = "test-support")]
#[test]
fn display_names_a_test_actor_by_its_path_alone() {
  let original = reference(3, 0, "child").with_uid(42).with_kind(ActorRefKind::TestActor);
  assert_eq!(
    original.to_string(),
    format!("TestActor[{}]", original.path()),
    "TestActorRef.toString is TestActor[<path>], without the uid"
  );
  assert_eq!(original.clone().to_string(), original.to_string(), "a clone is still a test actor");
}

#[test]
fn a_clone_and_a_detached_noop_keep_the_uid() {
  let original = reference(9, 3, "child").with_uid(77);
  assert_eq!(original.clone().to_string(), original.to_string(), "a clone names the same incarnation");
  assert_eq!(original.detached_noop().to_string(), original.to_string(), "a detached no-op names the same incarnation");
}

#[test]
fn a_detached_noop_keeps_the_identity_and_path_over_a_separate_delivery() {
  // The colliding reference the UidClash case watches must collide with the old
  // child (same identifier and generation) and carry its full path, while
  // posting into a delivery entity of its own.
  let original = reference(9, 3, "child");
  let detached = original.detached_noop();
  assert!(detached == original, "the detached reference must keep the identity it was made from");
  assert_eq!(detached.path(), original.path(), "the detached reference must carry the original path");
  assert!(
    !detached.shares_endpoint_with(&original),
    "the detached reference must post into a separate delivery entity"
  );
  assert!(detached.is_detached(), "the detached reference must be tagged as no-op for the watch boundary");
  let cloned = original.clone();
  assert!(!cloned.is_detached(), "a clone of the original must not become no-op");
  assert!(!original.is_detached(), "the original handle must not be tagged as no-op");
}

// What the tests of stage 3 read of a handle's mailbox (#252).
impl ActorRef {
  /// Returns a weak handle to the actor's mailbox, for a test that the
  /// mailbox goes away.
  pub(crate) fn mailbox_weak(&self) -> Weak<Mailbox<ActorCell>> {
    Arc::downgrade(self.mailbox_endpoint().unwrap_or_else(|| panic!("{self:?} has no mailbox")))
  }

  /// Returns how many strong handles the actor's mailbox has, for a test
  /// that no clone leaks.
  pub(crate) fn mailbox_strong_count(&self) -> usize {
    Arc::strong_count(self.mailbox_endpoint().unwrap_or_else(|| panic!("{self:?} has no mailbox")))
  }

  /// Returns how many handles share what this handle names, for a test that
  /// counts what a send clones.
  pub(crate) fn handle_strong_count(&self) -> usize {
    self.core.as_ref().map_or(0, Arc::strong_count)
  }
}

#[test]
fn a_weak_handle_upgrades_to_the_same_actor_while_a_handle_exists() {
  let original = reference(3, 1, "weak");
  let weak = original.downgrade();
  let upgraded = weak.upgrade().expect("a handle to the actor still exists");
  assert!(upgraded == original, "the upgraded handle names the same actor");
  assert_eq!(upgraded.path(), original.path(), "the upgraded handle keeps the path");
  assert!(upgraded.shares_endpoint_with(&original), "the upgraded handle posts through the same handle");
}

#[test]
fn a_weak_handle_does_not_keep_the_actor_alive() {
  let original = reference(4, 0, "gone");
  let weak = original.downgrade();
  drop(original);
  assert!(weak.upgrade().is_none(), "no handle to the actor is left");
}

#[test]
fn a_weak_handle_does_not_count_an_equal_handle_made_on_its_own() {
  let original = reference(5, 0, "twin");
  let twin = reference(5, 0, "twin");
  let weak = original.downgrade();
  assert!(twin == original, "both handles name the same actor");
  drop(original);
  assert!(weak.upgrade().is_none(), "the twin shares nothing with the weak handle");
}

#[test]
#[should_panic(expected = "a handle changes only before anything shares it")]
fn a_handle_with_a_clone_refuses_a_change() {
  let original = reference(6, 0, "shared");
  let _clone = original.clone();
  drop(original.with_kind(ActorRefKind::Child));
}

#[test]
#[should_panic(expected = "a handle changes only before anything shares it")]
fn a_handle_with_a_weak_handle_refuses_a_change() {
  let original = reference(6, 0, "watched");
  let _weak = original.downgrade();
  drop(original.with_kind(ActorRefKind::Child));
}

fn reference_at(id: u64, system: &str, elements: &[&str], uid: i32) -> ActorRef {
  let root = RootActorPath::new(Address::new("pekko", system));
  let path = elements.iter().fold(ActorPath::from_root(root), |path, element| path.with_child(element));
  ActorRef::new(id, 0, path, Arc::new(SilentBoundary)).with_uid(uid)
}

// Pekko v2.0.0 ActorPath.scala:335-339 and :509-522, ActorRef.scala:127-131.
#[test]
fn compare_to_orders_by_the_last_name_first_as_pekko_does() {
  let xb = reference_at(1, "S", &["user", "x", "b"], 1);
  let ya = reference_at(2, "S", &["user", "y", "a"], 1);
  assert_eq!(xb.compare_to(&ya), Ordering::Greater, "the leaf `b` decides before the parents `x` and `y`");
  assert_eq!(ya.compare_to(&xb), Ordering::Less);
}

#[test]
fn compare_to_orders_the_path_that_reaches_its_root_first_after_the_other() {
  let a = reference_at(1, "S", &["a"], 1);
  let aa = reference_at(2, "S", &["a", "a"], 1);
  assert_eq!(a.compare_to(&aa), Ordering::Greater, "a root compares greater than a child path");
  assert_eq!(aa.compare_to(&a), Ordering::Less);
  let root = reference_at(3, "S", &[], 0);
  assert_eq!(root.compare_to(&a), Ordering::Greater);
}

#[test]
fn compare_to_compares_two_roots_by_their_text() {
  let a = reference_at(1, "A", &["user"], 1);
  let b = reference_at(2, "B", &["user"], 1);
  assert_eq!(a.compare_to(&b), Ordering::Less, "pekko://A/ sorts before pekko://B/");
  assert_eq!(b.compare_to(&a), Ordering::Greater);
}

#[test]
fn compare_to_breaks_a_tie_of_paths_with_the_signed_uid() {
  let earlier = reference_at(1, "S", &["user", "a"], -5);
  let later = reference_at(2, "S", &["user", "a"], 3);
  assert_eq!(earlier.compare_to(&later), Ordering::Less);
  assert_eq!(later.compare_to(&earlier), Ordering::Greater);
  let same = reference_at(3, "S", &["user", "a"], 3);
  assert_eq!(later.compare_to(&same), Ordering::Equal, "the handle identity does not take part");
}

#[test]
fn for_remote_path_preserves_remote_address_and_uid() {
  let path = ActorPath::from_string("pekko://peer@10.0.0.2:2552/user/worker#77").expect("valid remote path");
  let remote = ActorRef::for_remote_path(path.clone());
  assert_eq!(remote.path(), path);
  assert_eq!(remote.uid(), 77);
  assert_eq!(remote.path().to_serialization_format(), "pekko://peer@10.0.0.2:2552/user/worker#77");
  assert_eq!(remote.to_string(), "Actor[pekko://peer@10.0.0.2:2552/user/worker#77]");
  assert!(!remote.is_terminated());
  assert!(!remote.is_dead_letters());
  assert!(!remote.is_empty_local());
}

fn hash_of<T: Hash>(value: &T) -> u64 {
  struct FnvHasher(u64);
  impl Hasher for FnvHasher {
    fn finish(&self) -> u64 {
      self.0
    }

    fn write(&mut self, bytes: &[u8]) {
      for byte in bytes {
        self.0 ^= u64::from(*byte);
        self.0 = self.0.wrapping_mul(0x1000_0000_01b3);
      }
    }
  }
  let mut hasher = FnvHasher(0xcbf2_9ce4_8422_2325);
  value.hash(&mut hasher);
  hasher.finish()
}

#[test]
fn for_remote_path_uses_stable_path_and_uid_equality_and_hash() {
  let same_a =
    ActorRef::for_remote_path(ActorPath::from_string("pekko://peer@10.0.0.2:2552/user/worker#77").expect("path"));
  let same_b =
    ActorRef::for_remote_path(ActorPath::from_string("pekko://peer@10.0.0.2:2552/user/worker#77").expect("path"));
  let other_uid =
    ActorRef::for_remote_path(ActorPath::from_string("pekko://peer@10.0.0.2:2552/user/worker#78").expect("path"));
  let no_uid_a =
    ActorRef::for_remote_path(ActorPath::from_string("pekko://peer@10.0.0.2:2552/user/worker").expect("path"));
  let no_uid_b =
    ActorRef::for_remote_path(ActorPath::from_string("pekko://peer@10.0.0.2:2552/user/worker").expect("path"));
  let other_path =
    ActorRef::for_remote_path(ActorPath::from_string("pekko://peer@10.0.0.2:2552/user/other#77").expect("path"));
  let other_port =
    ActorRef::for_remote_path(ActorPath::from_string("pekko://peer@10.0.0.2:2553/user/worker#77").expect("path"));
  let local = reference(1, 0, "worker").with_uid(77);

  assert_eq!(same_a, same_b, "separately constructed remote refs with matching path and uid must be equal");
  assert_eq!(hash_of(&same_a), hash_of(&same_b), "equal remote refs must produce identical hashes");
  assert_eq!(no_uid_a, no_uid_b, "remote refs without uid must also compare equal");
  assert_eq!(hash_of(&no_uid_a), hash_of(&no_uid_b));

  assert_ne!(same_a, other_uid, "different uids on the same remote path must not compare equal");
  assert_ne!(same_a, no_uid_a, "defined uid and undefined uid must not compare equal");
  assert_ne!(same_a, other_path, "different paths must not compare equal");
  assert_ne!(same_a, other_port, "different ports must not compare equal");
  assert_ne!(same_a, local, "a remote ref must never compare equal to a local ref");
}

#[test]
#[should_panic(expected = "remote actor ref path must carry a host address")]
fn for_remote_path_rejects_hostless_local_path() {
  let local = ActorPath::from_string("pekko://local/user/a").expect("valid local path");
  let _ = ActorRef::for_remote_path(local);
}

#[test]
fn is_no_sender_distinguishes_no_sender_stand_ins_from_other_refs() {
  let ignore = ActorRef::ignore();
  let remote = ActorRef::for_remote_path(ActorPath::from_string("pekko://peer@10.0.0.2:2552/user/a#1").expect("path"));
  let local = reference(1, 0, "worker");

  assert!(ignore.no_sender().is_no_sender());
  assert!(remote.no_sender().is_no_sender());
  assert!(!ignore.is_no_sender());
  assert!(!remote.is_no_sender());
  assert!(!local.is_no_sender());
}
