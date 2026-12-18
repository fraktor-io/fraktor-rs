// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! What completing an `ask` hands to the side that completed it.

use alloc::sync::Arc;

use fraktor_actor_kernel::kernel::{actor::scheduler::Cancellable, actor::FunctionRef};

/// The outcome of [`AskSlot::complete`](crate::internal::adapter::ask::AskSlot::complete).
pub(crate) struct AskCompletion {
  /// Whether this call completed the ask; a later call loses.
  pub(crate) won: bool,
  /// The timeout's cancellable, which the winner of a reply cancels.
  pub(crate) cancellable: Option<Arc<dyn Cancellable>>,
  /// The reply reference, which the asking actor removes once it handles the
  /// completion, as Pekko's `PromiseActorRef` stops once completed.
  pub(crate) reply: Option<FunctionRef>,
}
