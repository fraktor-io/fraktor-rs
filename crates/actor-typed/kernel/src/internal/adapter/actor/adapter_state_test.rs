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

use core::mem::size_of;

use super::ActorAdapterState;
use crate::internal::adapter::actor::ActorAdapter;

#[test]
fn adapter_state_stays_one_pointer_wide_until_cold_context_is_touched() {
  assert_eq!(size_of::<ActorAdapterState<u64>>(), size_of::<usize>());
  assert!(
    size_of::<ActorAdapter<u64>>() <= 64,
    "ActorAdapter<u64> grew to {} bytes (expected <= 64 bytes)",
    size_of::<ActorAdapter<u64>>()
  );
}
