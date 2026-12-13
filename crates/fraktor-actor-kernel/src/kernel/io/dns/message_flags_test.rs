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

//! Unit tests for [`MessageFlags`](super::MessageFlags).

use super::MessageFlags;

#[test]
fn a_truncated_recursive_answer_has_its_bits_set() {
  let flags = MessageFlags::new(0x8380);
  assert_eq!(flags.bits(), 0x8380);
  assert!(flags.is_answer());
  assert!(!flags.is_query());
  assert!(flags.is_truncated());
  assert!(flags.is_recursion_desired());
  assert!(flags.is_recursion_available());
  assert!(!flags.is_authoritative_answer());
}

#[test]
fn a_recursive_query_has_only_the_rd_bit() {
  let flags = MessageFlags::new(0x0100);
  assert!(flags.is_query());
  assert!(!flags.is_answer());
  assert!(!flags.is_truncated());
  assert!(flags.is_recursion_desired());
  assert!(!flags.is_recursion_available());
}

#[test]
fn the_aa_bit_is_bit_ten() {
  assert!(MessageFlags::new(1 << 10).is_authoritative_answer());
  assert!(!MessageFlags::new(1 << 9).is_authoritative_answer());
}
