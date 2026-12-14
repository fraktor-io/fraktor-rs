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

//! Unit tests for the shared, parent-linked form of
//! [`ActorPath`](super::ActorPath): it renders, compares and hashes as the
//! list of its element names does, however the path was built.

use alloc::{
  format,
  string::{String, ToString},
  vec,
  vec::Vec,
};
use core::cmp::Ordering;
use std::hash::{BuildHasher, RandomState};
use std::thread;

use super::ActorPath;
use crate::kernel::actor::actor_path::RootActorPath;
use fraktor_actor_kernel_domain::actor::Address;

fn root() -> ActorPath {
  ActorPath::from_root(RootActorPath::new(Address::new("pekko", "mysys")))
}

fn built(names: &[&str]) -> ActorPath {
  names.iter().fold(root(), |path, name| path.with_child(name))
}

#[test]
fn a_built_path_equals_the_parsed_one_and_hashes_the_same() {
  let state = RandomState::new();
  let built = built(&["user", "a", "b"]);
  let parsed = ActorPath::from_string("pekko://mysys/user/a/b").expect("a valid path");
  let listed = ActorPath::new(
    RootActorPath::new(Address::new("pekko", "mysys")),
    vec![String::from("user"), String::from("a"), String::from("b")],
  );
  assert_eq!(built, parsed);
  assert_eq!(built, listed);
  assert_eq!(state.hash_one(&built), state.hash_one(&parsed));
  assert_eq!(state.hash_one(&built), state.hash_one(&listed));
}

#[test]
fn paths_that_differ_in_one_name_or_in_depth_or_root_are_not_equal() {
  assert_ne!(built(&["user", "a"]), built(&["user", "b"]));
  assert_ne!(built(&["user", "a"]), built(&["system", "a"]));
  assert_ne!(built(&["user"]), built(&["user", "a"]));
  let other_root = ActorPath::from_root(RootActorPath::new(Address::new("pekko", "other"))).with_child("user");
  assert_ne!(built(&["user"]), other_root);
}

#[test]
fn a_path_renders_its_names_from_the_root() {
  let path = built(&["user", "a", "b"]);
  assert_eq!(format!("{path}"), "pekko://mysys/user/a/b");
  assert_eq!(path.to_string_without_address(), "/user/a/b");
  assert_eq!(path.elements(), vec!["user", "a", "b"]);
  assert_eq!(path.name(), "b");
  assert_eq!(
    format!("{path:?}"),
    format!("ActorPath {{ root: {:?}, elements: [\"user\", \"a\", \"b\"] }}", path.root())
  );
}

#[test]
fn the_parent_of_a_child_is_the_path_it_was_built_from() {
  let parent = built(&["user", "a"]);
  let child = parent.with_child("b");
  assert_eq!(child.parent(), parent);
  assert_eq!(child.parent().parent(), built(&["user"]));
  assert_eq!(child.root(), parent.root());
  let (above, name) = child.parent_and_name().expect("a child has a parent");
  assert_eq!((above, name), (&parent, "b"));
}

#[test]
fn the_root_is_its_own_parent_and_has_one_empty_element() {
  let root = root();
  assert!(root.is_root());
  assert!(root.parent_and_name().is_none());
  assert_eq!(root.parent(), root);
  assert_eq!(root.elements(), vec![String::new()]);
  assert_eq!(root.name(), "/");
  assert_eq!(format!("{root}"), "pekko://mysys/");
  assert_eq!(root.to_string_without_address(), "/");
  assert_eq!(format!("{root:?}"), format!("ActorPath {{ root: {:?}, elements: [] }}", root.root()));
}

#[test]
fn paths_order_from_the_last_name_as_before() {
  let names: Vec<ActorPath> = ["b", "a", "c"].iter().map(|name| built(&["user", name])).collect();
  let mut sorted = names.clone();
  sorted.sort_by(ActorPath::compare_to);
  let rendered: Vec<String> = sorted.iter().map(ActorPath::to_string_without_address).collect();
  assert_eq!(rendered, ["/user/a", "/user/b", "/user/c"]);
  assert_eq!(built(&["a"]).compare_to(&built(&["user", "a"])), Ordering::Greater);
}

const DEEP: usize = 100_000;
const SMALL_STACK: usize = 256 * 1024;

fn on_a_small_stack(check: impl FnOnce() + Send + 'static) {
  thread::Builder::new()
    .stack_size(SMALL_STACK)
    .spawn(check)
    .expect("spawn a thread with a small stack")
    .join()
    .expect("the check ran within the small stack");
}

#[test]
fn a_deep_path_is_built_rendered_hashed_and_dropped_within_a_small_stack() {
  on_a_small_stack(|| {
    let state = RandomState::new();
    let deep = (0..DEEP).fold(root(), |path, _| path.with_child("a"));
    let rendered = format!("{deep}");
    assert_eq!(rendered.len(), "pekko://mysys/".len() + DEEP * 2 - 1);
    assert_eq!(deep.root(), root().root());
    let parsed = ActorPath::from_string(&rendered).expect("a valid deep path");
    assert_eq!(deep, parsed);
    assert_eq!(state.hash_one(&deep), state.hash_one(&parsed));
    drop(parsed);
    drop(deep);
  });
}

#[test]
fn dropping_a_deep_path_keeps_the_ancestors_another_path_holds() {
  on_a_small_stack(|| {
    let middle = (0..DEEP).fold(root(), |path, _| path.with_child("a"));
    let deep = (0..DEEP).fold(middle.clone(), |path, _| path.with_child("b"));
    drop(deep);
    assert_eq!(middle.elements().len(), DEEP);
    assert_eq!(middle.name(), "a");
    assert_eq!(middle.parent().elements().len(), DEEP - 1);
    drop(middle);
  });
}

#[test]
fn from_string_rejects_non_numeric_uid_fragments() {
  for malformed in [
    "pekko://system@host:2552/user/a#f",
    "pekko://system@host:2552/user/a?x#f",
    "pekko://system@host:2552/user/a#x",
    "pekko://system@host:2552/user/a#",
    "pekko://system@host:2552/user/a#-",
    "pekko://system@host:2552/user/a#+",
    "pekko://system@host:2552/user/a#1a",
    "pekko://system@host:2552/user/a#2147483648",
    "pekko://system@host:2552/user/a#-2147483649",
    "pekko://system/#f",
  ] {
    assert!(ActorPath::from_string(malformed).is_none(), "expected None for {malformed}");
  }
}

#[test]
fn from_string_reads_numeric_uid_and_preserves_equality_and_serialization_format() {
  let with_uid = ActorPath::from_string("pekko://system@host:2552/user/a#1").expect("numeric uid parses");
  let without_uid = ActorPath::from_string("pekko://system@host:2552/user/a").expect("plain path parses");
  assert_eq!(with_uid.uid(), 1);
  assert_eq!(with_uid.name(), "a");
  assert_eq!(with_uid.to_string(), "pekko://system@host:2552/user/a");
  assert_eq!(with_uid.to_serialization_format(), "pekko://system@host:2552/user/a#1");
  assert_eq!(with_uid, without_uid);

  let negative_uid = ActorPath::from_string("pekko://system@host:2552/user/a#-42").expect("negative uid parses");
  assert_eq!(negative_uid.uid(), -42);
  assert_eq!(negative_uid.to_serialization_format(), "pekko://system@host:2552/user/a#-42");

  let zero_uid = ActorPath::from_string("pekko://system@host:2552/user/a#0").expect("zero uid parses");
  assert_eq!(zero_uid.uid(), 0);
  assert_eq!(zero_uid.to_serialization_format(), "pekko://system@host:2552/user/a");

  let with_query =
    ActorPath::from_string("pekko://system@host:2552/user/a?x#1").expect("query with numeric uid parses");
  assert_eq!(with_query.uid(), 1);
  assert_eq!(with_query.to_serialization_format(), "pekko://system@host:2552/user/a#1");

  let root_fragment = ActorPath::from_string("pekko://system#f").expect("root without slash drops fragment per Pekko");
  assert!(root_fragment.is_root());
  assert_eq!(root_fragment.uid(), 0);

  let slash_numeric = ActorPath::from_string("pekko://system/#1").expect("slash with numeric uid parses");
  assert_eq!(slash_numeric.name(), "");
  assert_eq!(slash_numeric.uid(), 1);

  let arabic_indic_uid =
    ActorPath::from_string("pekko://system@host:2552/user/a#\u{0661}").expect("BMP Arabic-Indic digit parses");
  assert_eq!(arabic_indic_uid.uid(), 1);
  assert_eq!(arabic_indic_uid.to_serialization_format(), "pekko://system@host:2552/user/a#1");

  let fullwidth_uid =
    ActorPath::from_string("pekko://system@host:2552/user/a#-\u{FF14}\u{FF12}").expect("BMP fullwidth digits parse");
  assert_eq!(fullwidth_uid.uid(), -42);
  assert_eq!(fullwidth_uid.to_serialization_format(), "pekko://system@host:2552/user/a#-42");

  assert!(
    ActorPath::from_string("pekko://system@host:2552/user/a#\u{1D7CF}").is_none(),
    "supplementary-plane decimal digits are rejected by Java Integer.parseInt"
  );

  let child_of_uid = with_uid.with_child("b");
  assert_eq!(child_of_uid.uid(), 0);
  assert_eq!(child_of_uid.to_serialization_format(), "pekko://system@host:2552/user/a/b");
}
