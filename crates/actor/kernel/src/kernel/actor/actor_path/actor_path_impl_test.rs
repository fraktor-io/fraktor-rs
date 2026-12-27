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
use core::{
  cmp::Ordering,
  fmt,
  hash::{Hash, Hasher},
};
use std::collections::hash_map::DefaultHasher;
use std::hash::{BuildHasher, RandomState};
use std::thread;

use super::ActorPath;
use crate::kernel::actor::actor_path::RootActorPath;
use crate::kernel::sync::Arc;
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

/// `scripts/condition_one_coverage.py` counts a copy of the path in a handle as
/// one `Arc` clone, which is right as long as a path is one shared pointer.
#[test]
fn a_path_is_one_shared_pointer() {
  assert_eq!(size_of::<ActorPath>(), size_of::<Arc<()>>());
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
  let mut sorted = names;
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

// Pekko v2.0.0 does not promise that every parsed path renders back to an equal
// path (#1069). `AddressFromURIString.unapply` (Address.scala:191-203) takes the
// system name from `URI.getUserInfo`, which decodes %-escapes, and
// `Address.toString` (Address.scala:88-95) appends that name with no escaping.
// A `#uid` element with no name becomes a child named "" (`ActorPath./`,
// ActorPath.scala:367-370, with `ActorCell.splitNameAndUid`), which renders as
// its parent. The expected sets below were measured with `java.net.URI`.

fn reparsed(path: &ActorPath) -> Option<ActorPath> {
  ActorPath::from_string(&path.to_string())
}

#[test]
fn the_fuzzed_input_parses_and_renders_a_system_name_that_does_not_parse_again() {
  let path = ActorPath::from_string("k://eeeA;+-A:+%fe%0e!!@l:0").expect("Pekko accepts the fuzzed input");
  let address = path.root().address();
  assert_eq!(address.system(), "eeeA;+-A:+\u{FFFD}\u{0E}!!");
  assert_eq!(address.host(), Some("l"));
  assert_eq!(address.port(), Some(0));
  assert_eq!(path.to_string(), "k://eeeA;+-A:+\u{FFFD}\u{0E}!!@l:0/");
  assert!(reparsed(&path).is_none(), "the raw control character is not legal user info");
}

#[test]
fn an_escaped_ascii_system_character_round_trips_only_when_user_info_holds_it_raw() {
  let mut round_trip = Vec::new();
  let mut reparse_none = Vec::new();
  let mut reparse_different = Vec::new();
  for byte in 0_u8..0x80 {
    let input = format!("k://s%{byte:02X}s@h:1/a");
    let path = ActorPath::from_string(&input).unwrap_or_else(|| panic!("Pekko accepts {input}"));
    assert_eq!(path.root().address().system(), format!("s{}s", char::from(byte)));
    match reparsed(&path) {
      | Some(again) if again == path => round_trip.push(byte),
      | Some(_) => reparse_different.push(byte),
      | None => reparse_none.push(byte),
    }
  }
  let raw_user_info: Vec<u8> =
    (0_u8..0x80).filter(|byte| byte.is_ascii_alphanumeric() || b"!$&'()*+,-.:;=_~".contains(byte)).collect();
  assert_eq!(round_trip, raw_user_info);
  assert_eq!(reparse_different, b"#/?".to_vec());
  let reparse_none_expected: Vec<u8> =
    (0_u8..0x80).filter(|byte| !raw_user_info.contains(byte) && !b"#/?".contains(byte)).collect();
  assert_eq!(reparse_none, reparse_none_expected);
}

#[test]
fn an_escaped_non_ascii_system_character_round_trips_unless_it_is_a_control_or_space_character() {
  for (escape, round_trips) in [
    ("%C2%85", false),
    ("%C2%A0", false),
    ("%E2%80%A8", false),
    ("%E3%80%80", false),
    ("%E2%80%8B", true),
    ("%C2%AD", true),
  ] {
    let input = format!("k://s{escape}s@h:1/a");
    let path = ActorPath::from_string(&input).unwrap_or_else(|| panic!("Pekko accepts {input}"));
    let expected = if round_trips { Some(path.clone()) } else { None };
    assert_eq!(reparsed(&path), expected, "{input} renders as {path}");
  }
}

#[test]
fn a_decoded_separator_in_the_system_name_renders_a_different_path() {
  let slash = ActorPath::from_string("k://s%2Fx@h:1/a").expect("Pekko accepts an escaped slash in user info");
  assert_eq!(slash.to_string(), "k://s/x@h:1/a");
  let again = reparsed(&slash).expect("the rendering reads as a local path");
  assert_eq!(again.root().address().system(), "s");
  assert_eq!(again.root().address().host(), None);
  assert_eq!(again.elements(), vec![String::from("x@h:1"), String::from("a")]);

  let query = ActorPath::from_string("k://s%3Fx@h:1/a").expect("Pekko accepts an escaped question mark in user info");
  assert_eq!(query.to_string(), "k://s?x@h:1/a");
  assert_eq!(reparsed(&query).expect("the rendering reads as a local root").to_string(), "k://s/");
}

#[test]
fn an_escaped_percent_sign_decodes_one_level_per_parse() {
  let twice = ActorPath::from_string("k://%252541@h:1/a").expect("Pekko accepts an escaped percent sign");
  assert_eq!(twice.root().address().system(), "%2541");
  let once = reparsed(&twice).expect("the rendering holds a well-formed escape");
  assert_eq!(once.root().address().system(), "%41");
  let plain = reparsed(&once).expect("the rendering holds a well-formed escape");
  assert_eq!(plain.root().address().system(), "A");
  assert_eq!(reparsed(&plain), Some(plain));
}

#[test]
fn a_uid_element_with_no_name_renders_as_its_parent() {
  let path = ActorPath::from_string("k://s/user/#5").expect("Pekko accepts a uid with no name");
  assert_eq!(path.name(), "");
  assert_eq!(path.uid(), 5);
  assert_eq!(path.to_string(), "k://s/user/");
  let again = reparsed(&path).expect("the rendering parses");
  assert_eq!(again, built_from("k", "s", &["user"]));
  assert_ne!(again, path);
}

#[test]
fn a_well_formed_path_renders_to_an_equal_path() {
  for input in [
    "pekko://mysys/",
    "pekko://mysys",
    "pekko://mysys/user/a/b",
    "pekko://my-sys_1@host.example:2552/user/a%20b/c#7",
    "pekko://sys@127.0.0.1:0/user",
    "pekko://sys@[::1]:65535/user",
    "pekko://sys@h:00/user",
    "PEKKO://a.b:c;d&e=f+g$h,i!j~k*l'm(n)o@h:1/user/-_.*$+:@&=,!~';",
    "k://s%C3%A9@h:1/a",
    "k://s%fe@h:1/a",
    "k://s\u{00E9}@h:1/a",
  ] {
    let path = ActorPath::from_string(input).unwrap_or_else(|| panic!("{input} parses"));
    assert_eq!(reparsed(&path), Some(path.clone()), "{input} renders as {path}");
  }
}

fn built_from(protocol: &str, system: &str, names: &[&str]) -> ActorPath {
  let root = ActorPath::from_root(RootActorPath::new(Address::new(protocol, system)));
  names.iter().fold(root, |path, name| path.with_child(name))
}

struct Fnv1aHasher(u64);

impl Fnv1aHasher {
  fn new() -> Self {
    Self(0xcbf2_9ce4_8422_2325)
  }
}

impl Hasher for Fnv1aHasher {
  fn finish(&self) -> u64 {
    self.0
  }

  fn write(&mut self, bytes: &[u8]) {
    for &byte in bytes {
      self.0 ^= u64::from(byte);
      self.0 = self.0.wrapping_mul(0x0100_0000_01b3);
    }
  }
}

fn deterministic_hashes<T: Hash>(value: &T) -> (u64, u64) {
  let mut std_hasher = DefaultHasher::new();
  value.hash(&mut std_hasher);
  let mut fnv_hasher = Fnv1aHasher::new();
  value.hash(&mut fnv_hasher);
  (std_hasher.finish(), fnv_hasher.finish())
}

fn assert_eq_hash_laws<T: Eq + Hash + fmt::Debug>(samples: &[T]) {
  for (i, a) in samples.iter().enumerate() {
    assert!(PartialEq::eq(a, a), "PartialEq reflexivity violated at index {i}: {a:?}");
    assert_eq!(deterministic_hashes(a), deterministic_hashes(a), "Hash determinism violated at index {i}: {a:?}");
    for (j, b) in samples.iter().enumerate() {
      let ab = a == b;
      let ba = b == a;
      assert_eq!(ab, ba, "PartialEq symmetry violated at ({i}, {j}): {a:?} vs {b:?}");
      if ab {
        assert_eq!(
          deterministic_hashes(a),
          deterministic_hashes(b),
          "Eq/Hash consistency violated at ({i}, {j}): {a:?} vs {b:?}"
        );
      }
      for (k, c) in samples.iter().enumerate() {
        if ab && b == c {
          assert!(a == c, "PartialEq transitivity violated at ({i}, {j}, {k}): {a:?}, {b:?}, {c:?}");
        }
      }
    }
  }
}

#[test]
fn actor_path_satisfies_eq_and_hash_trait_laws() {
  let local_root = root();
  let remote_root = ActorPath::from_root(RootActorPath::new(Address::with_host_port("pekko", "mysys", "host", 2552)));
  let empty_host_root = ActorPath::from_root(RootActorPath::new(Address::with_host_port("pekko", "mysys", "", 0)));
  let built_ab = built(&["user", "a", "b"]);
  let cloned_ab = built_ab.clone();
  let parsed_ab = ActorPath::from_string("pekko://mysys/user/a/b").expect("valid path");
  let listed_ab = ActorPath::new(
    RootActorPath::new(Address::new("pekko", "mysys")),
    vec![String::from("user"), String::from("a"), String::from("b")],
  );
  let with_uid_1 = ActorPath::from_string("pekko://mysys/user/a/b#1").expect("valid path with uid");
  let with_uid_neg = ActorPath::from_string("pekko://mysys/user/a/b#-42").expect("valid path with negative uid");
  let with_uid_0 = ActorPath::from_string("pekko://mysys/user/a/b#0").expect("valid path with zero uid");

  let samples = vec![
    local_root,
    ActorPath::from_string("pekko://mysys/").expect("valid root"),
    remote_root.clone(),
    ActorPath::from_string("pekko://mysys@host:2552/").expect("valid remote root"),
    empty_host_root,
    built(&["user"]),
    built(&["user", "a"]),
    built(&["system", "a"]),
    built(&["user", "b"]),
    built_ab,
    cloned_ab,
    parsed_ab,
    listed_ab,
    with_uid_1,
    with_uid_neg,
    with_uid_0,
    remote_root.with_child("user").with_child("a").with_child("b"),
    ActorPath::from_string("pekko://mysys/#1").expect("empty child with uid"),
    built_from("pekko", "other", &["user", "a", "b"]),
    ActorPath::from_string("pekko://mysys/user/a%20b").expect("escaped element"),
  ];

  assert_eq_hash_laws(&samples);
}

#[test]
fn identity_cmp_is_equal_exactly_for_equal_paths_and_reverses() {
  let texts = [
    "pekko://sys@host:1/user/a",
    "pekko://sys@host:1/user/b",
    "pekko://sys@host:1/user/a/a",
    "pekko://sys@host:1/user",
    "pekko://sys@host:1/",
    "pekko://sys@host:2/user/a",
    "pekko://sys@other:1/user/a",
    "pekko://more@host:1/user/a",
    "tcp://sys@host:1/user/a",
    "pekko://sys/user/a",
  ];
  let parse = |text: &str| ActorPath::from_string(text).expect("a valid path");
  for left in texts {
    for right in texts {
      let order = parse(left).identity_cmp(&parse(right));
      assert_eq!(order.is_eq(), left == right, "{left} and {right}");
      assert_eq!(order, parse(right).identity_cmp(&parse(left)).reverse(), "{left} and {right}");
    }
  }
}
