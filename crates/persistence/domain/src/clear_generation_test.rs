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

use super::ClearGeneration;

const NEVER: ClearGeneration = ClearGeneration { raw: 0 };
const LAST: ClearGeneration = ClearGeneration { raw: u64::MAX };

const fn at(raw: u64) -> ClearGeneration {
  ClearGeneration { raw }
}

#[test]
fn each_clear_has_the_next_generation_until_the_last_one() {
  assert_eq!(ClearGeneration::default(), NEVER);
  assert_eq!(NEVER.next(), Some(at(1)));
  assert_eq!(at(u64::MAX - 1).next(), Some(LAST));
  assert_eq!(LAST.next(), None);
}

#[test]
fn no_clear_overtakes_a_write_that_began_with_it_or_after_it() {
  for begun in [NEVER, at(1), at(7), LAST] {
    assert!(!begun.is_overtaken(NEVER, NEVER));
    assert!(!begun.is_overtaken(begun, begun));
  }
  assert!(!at(7).is_overtaken(at(6), at(5)));
  assert!(!LAST.is_overtaken(at(u64::MAX - 1), NEVER));
}

#[test]
fn a_later_clear_of_the_store_or_of_the_id_overtakes_the_write() {
  for (begun, clear) in [(NEVER, at(1)), (at(7), at(8)), (NEVER, LAST), (at(u64::MAX - 1), LAST)] {
    assert!(begun.is_overtaken(clear, NEVER), "a clear of the whole store");
    assert!(begun.is_overtaken(NEVER, clear), "a clear of the persistence id");
    assert!(begun.is_overtaken(clear, clear));
  }
}
