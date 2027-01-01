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

//! Collection and indexing data structures ported from `org.apache.pekko.util`.

pub mod bounded_blocking_queue;
#[cfg_attr(
  not(test),
  expect(
    dead_code,
    unused_imports,
    reason = "a port of a Pekko utility that no production code of the kernel uses yet (#1203)"
  )
)]
pub(crate) mod double_linked_list;
#[cfg_attr(
  not(test),
  expect(
    dead_code,
    unused_imports,
    reason = "a port of a Pekko utility that no production code of the kernel uses yet (#1203)"
  )
)]
pub(crate) mod frequency_list;
pub mod frequency_sketch;
#[cfg_attr(
  not(test),
  expect(
    dead_code,
    unused_imports,
    reason = "a port of a Pekko utility that no production code of the kernel uses yet (#1203)"
  )
)]
pub(crate) mod immutable_int_map;
pub mod index;
pub mod message_buffer;
#[cfg_attr(
  not(test),
  expect(
    dead_code,
    unused_imports,
    reason = "a port of a Pekko utility that no production code of the kernel uses yet (#1203)"
  )
)]
pub(crate) mod recency_list;
#[cfg_attr(
  not(test),
  expect(
    dead_code,
    unused_imports,
    reason = "a port of a Pekko utility that no production code of the kernel uses yet (#1203)"
  )
)]
pub(crate) mod segmented_recency_list;
pub mod typed_multi_map;
#[cfg(test)]
pub(crate) mod user_value_drop_test;
#[cfg(test)]
pub(crate) mod value_drop_mbt_test;
pub mod wildcard_index;
