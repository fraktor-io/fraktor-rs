// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Internal object-safe trait backing [`TimerKey`](crate::timer::TimerKey).

use core::{
  any::{Any, TypeId},
  fmt::Debug,
  hash::{Hash, Hasher},
};

/// Object-safe key representation supporting equality, hashing, and debug
/// formatting across arbitrary `Eq + Hash + Debug + Send + Sync + 'static`
/// key types.
pub(crate) trait TimerKeyInner: Debug + Send + Sync + 'static {
  fn as_any(&self) -> &dyn Any;
  fn key_type_id(&self) -> TypeId;
  fn eq_inner(&self, other: &dyn TimerKeyInner) -> bool;
  fn hash_inner(&self, state: &mut dyn Hasher);
}

impl<K: Eq + Hash + Debug + Send + Sync + 'static> TimerKeyInner for K {
  fn as_any(&self) -> &dyn Any {
    self
  }

  fn key_type_id(&self) -> TypeId {
    TypeId::of::<K>()
  }

  fn eq_inner(&self, other: &dyn TimerKeyInner) -> bool {
    match other.as_any().downcast_ref::<K>() {
      | Some(other_key) => self == other_key,
      | None => false,
    }
  }

  fn hash_inner(&self, mut state: &mut dyn Hasher) {
    TypeId::of::<K>().hash(&mut state);
    self.hash(&mut state);
  }
}
