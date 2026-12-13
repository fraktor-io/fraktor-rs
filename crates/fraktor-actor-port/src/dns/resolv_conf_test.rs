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

//! Unit tests for [`ResolvConf`](super::ResolvConf).

use alloc::{string::String, vec};

use super::ResolvConf;

// The accessors expose the values the parser built, in order.
#[test]
fn the_accessors_return_the_stored_search_list_and_ndots() {
  let conf = ResolvConf::new(vec![String::from("example.com"), String::from("example.net")], 3);
  assert_eq!(conf.search(), [String::from("example.com"), String::from("example.net")]);
  assert_eq!(conf.ndots(), 3);
}
