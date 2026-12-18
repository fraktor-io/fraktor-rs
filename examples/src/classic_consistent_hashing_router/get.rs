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

//! Request to read a value.

use fraktor_actor_kernel::kernel::routing::consistent_hashing::{ConsistentHashKey, ConsistentHashable};

/// Reads the value under `key`. It names its own hash key through `ConsistentHashable`.
#[derive(Clone, Debug)]
pub struct Get {
  /// Cache key.
  pub key: String,
}

impl ConsistentHashable for Get {
  fn consistent_hash_key(&self) -> ConsistentHashKey {
    ConsistentHashKey::from(self.key.as_str())
  }
}
