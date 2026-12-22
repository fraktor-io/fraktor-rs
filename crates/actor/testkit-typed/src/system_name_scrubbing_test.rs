// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2020-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Unit tests for `scrub_actor_system_name`.
//!
//! The expected names are what `TestKitUtils.scrubActorSystemName`'s regexes
//! (`testkit/src/main/scala/org/apache/pekko/testkit/TestKitUtils.scala:72-78`
//! in Pekko v2.0.0) return for the same input on a JVM.

use super::scrub_actor_system_name;

fn assert_scrubbed(name: &str, expected: &str) {
  assert_eq!(scrub_actor_system_name(name), expected, "scrubbing {name:?}");
}

#[test]
fn drops_the_package_name() {
  assert_scrubbed("scala.collection.immutable.Vector", "Vector");
  assert_scrubbed("java.util.HashMap", "HashMap");
  assert_scrubbed("trailing.", "");
}

#[test]
fn drops_the_package_name_on_the_first_line_only() {
  assert_scrubbed("pkg.Name\nother.Line", "Name_other_Line");
  assert_scrubbed("a.b\rc.d", "b_c_d");
}

#[test]
fn drops_the_anonymous_functions_and_classes() {
  assert_scrubbed("org.example.MySpec$$anonfun$1", "MySpec");
  assert_scrubbed("MySpec$Inner", "MySpec");
  assert_scrubbed("a$$", "a__");
  assert_scrubbed("a$$-b", "a__-b");
  assert_scrubbed("a$$$b", "a_");
}

#[test]
fn replaces_each_invalid_character_with_an_underscore() {
  assert_scrubbed(
    "actor~!sys-tem&Name#1%(with*invalid^ch@racter$)`",
    "actor__sys-tem_Name_1__with_invalid_ch_racter___",
  );
  assert_scrubbed("日本.語Spec", "_Spec");
  assert_scrubbed("x\u{1F600}y", "x_y");
}

#[test]
fn keeps_a_valid_name() {
  let valid = "abcdefghijklmnopqrstuvwxyz-ABCDEFGHIJKLMNOPQRSTUVWXYZ_0123456789_";
  assert_scrubbed(valid, valid);
}

#[test]
fn drops_the_multi_jvm_node_suffix() {
  assert_scrubbed("MultiJvmSpecMultiJvmNode12", "MultiJvmSpec");
  assert_scrubbed("MultiJvmNodeMultiJvmNode1x", "MultiJvmNodex");
}
