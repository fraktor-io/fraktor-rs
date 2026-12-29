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

use crate::actor_system::RuntimeChoice;

const fn name(choice: RuntimeChoice) -> &'static str {
  match choice {
    | RuntimeChoice::UseBoundary => "boundary",
    | RuntimeChoice::UseSetup => "setup",
    | RuntimeChoice::UseDefault => "default",
    | RuntimeChoice::RefuseNoDefault => "refused: none",
    | RuntimeChoice::RefuseBoth => "refused: both",
    | RuntimeChoice::RefuseAmbiguousDefault => "refused: ambiguous",
  }
}

#[test]
fn a_system_without_a_choice_starts_on_the_only_default() {
  for (defaults, expected) in
    [(0, "refused: none"), (1, "default"), (2, "refused: ambiguous"), (usize::MAX, "refused: ambiguous")]
  {
    assert_eq!(name(RuntimeChoice::decide(false, defaults, false)), expected, "{defaults} defaults");
  }
}

#[test]
fn a_choice_of_the_caller_goes_ahead_of_every_default() {
  for defaults in [0, 1, 2, usize::MAX] {
    assert_eq!(name(RuntimeChoice::decide(true, defaults, false)), "setup", "{defaults} defaults");
    assert_eq!(name(RuntimeChoice::decide(false, defaults, true)), "boundary", "{defaults} defaults");
  }
}

#[test]
fn two_choices_of_the_caller_are_refused() {
  for defaults in [0, 1, 2, usize::MAX] {
    assert_eq!(name(RuntimeChoice::decide(true, defaults, true)), "refused: both", "{defaults} defaults");
  }
}
