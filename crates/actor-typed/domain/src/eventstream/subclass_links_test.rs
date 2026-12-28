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

use alloc::vec::Vec;

use super::SubclassLinks;
use crate::eventstream::SubclassRoute;

fn routes(added: &[SubclassRoute<u32>]) -> Vec<(u32, u32, bool, bool)> {
  added.iter().map(|r| (r.from(), r.to(), r.continues_below(), r.continues_above())).collect()
}

#[test]
fn a_class_reaches_itself_without_a_declaration() {
  let links = SubclassLinks::<u32>::new();
  assert!(links.reaches(1, 1));
  assert!(!links.reaches(1, 0));
}

#[test]
fn a_chain_declared_from_the_bottom_reaches_the_top() {
  let mut links = SubclassLinks::new();
  assert_eq!(routes(&links.declare(2, 1)), [(2, 1, false, false)]);
  assert_eq!(routes(&links.declare(1, 0)), [(1, 0, false, false), (2, 0, true, false)]);
  assert!(links.reaches(2, 0));
  assert!(!links.reaches(0, 2));
}

#[test]
fn a_link_between_two_chains_joins_them_both_ways() {
  let mut links = SubclassLinks::new();
  links.declare(1, 0);
  links.declare(3, 2);
  let added = routes(&links.declare(2, 1));
  assert_eq!(added, [(2, 1, false, false), (2, 0, false, true), (3, 1, true, false), (3, 0, true, true)]);
}

#[test]
fn repeated_and_self_declarations_add_nothing() {
  let mut links = SubclassLinks::new();
  links.declare(1, 0);
  assert!(links.declare(1, 0).is_empty());
  assert!(links.declare(2, 2).is_empty());
}

#[test]
fn a_cycle_adds_no_self_route() {
  let mut links = SubclassLinks::new();
  links.declare(0, 1);
  assert_eq!(routes(&links.declare(1, 0)), [(1, 0, false, false)]);
  assert!(links.reaches(0, 1) && links.reaches(1, 0));
}
