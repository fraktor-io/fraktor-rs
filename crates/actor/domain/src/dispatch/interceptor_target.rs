// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, Version 2.0:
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

//! Which dispatcher instance can report to an interceptor.

use super::DispatcherKindTag;

/// Where a dispatcher keeps its interceptor.
#[cfg_attr(test, derive(Debug, PartialEq, Eq))]
pub enum InterceptorTarget<T> {
  /// The shared executor registration (`ActorModelSpec.scala:528-543`).
  Shared(T),
  /// The calling-thread dispatcher itself (`CallingThreadDispatcherModelSpec.scala:44-53`).
  CallingThread,
  /// No shared instance can report to the interceptor.
  Refused,
}

impl<T> InterceptorTarget<T> {
  /// Selects the registered dispatcher before consulting its configured kind.
  ///
  /// A registration pairs its pinned flag with the slot for the interceptor.
  /// A pinned configurator makes a fresh instance on every lookup
  /// (`Dispatchers.scala:395-404`), so it cannot share an interceptor.
  #[must_use]
  pub fn select(kind: Option<DispatcherKindTag>, registration: Option<(bool, T)>) -> Self {
    match registration {
      | Some((false, slot)) => Self::Shared(slot),
      | None if matches!(kind, Some(DispatcherKindTag::CallingThread)) => Self::CallingThread,
      | _ => Self::Refused,
    }
  }
}
