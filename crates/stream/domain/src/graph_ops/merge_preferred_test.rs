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

use super::{AfterPreferred, PreferredEmissions};

#[test]
fn a_third_preferred_element_is_blocked() {
  let one = PreferredEmissions::new().start().unwrap();
  let two = one.start().unwrap();
  assert_eq!(two.start(), None);
  assert!(two.blocks_secondary());
  assert!(!PreferredEmissions::new().blocks_secondary());
}

#[test]
fn the_preferred_input_goes_on_while_it_has_elements() {
  let two = PreferredEmissions::new().start().and_then(PreferredEmissions::start).unwrap();
  let (one, next) = two.on_emitted(true);
  assert_eq!(next, AfterPreferred::EmitPreferred);
  assert_eq!(one.start(), Some(two));
}

#[test]
fn the_secondary_inputs_follow_the_last_preferred_element() {
  let two = PreferredEmissions::new().start().and_then(PreferredEmissions::start).unwrap();
  let (one, next) = two.on_emitted(false);
  assert_eq!(next, AfterPreferred::Wait);
  assert_eq!(one.on_emitted(false), (PreferredEmissions::new(), AfterPreferred::EmitSecondary));
}
