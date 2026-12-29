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

//! A message on its way to a worker.

use fraktor_actor_kernel::kernel::Done;

use super::Origin;
use crate::actor_ref::ActorRef;

/// `Msg` and `ResendDurableMsg` (`WorkPullingProducerControllerImpl.scala:117-123`).
#[derive(Clone, Debug)]
pub(super) struct Job<T> {
  pub(super) message: T,
  pub(super) reply_to: Option<ActorRef<Done>>,
  pub(super) origin: Origin,
}
