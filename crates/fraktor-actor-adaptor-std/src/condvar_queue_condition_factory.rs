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

//! The factory of queue conditions that sleep on standard condition
//! variables.

use fraktor_actor_port::{QueueCondition, QueueConditionFactory};

use crate::condvar_queue_condition::CondvarQueueCondition;

/// Makes a [`CondvarQueueCondition`] for each condition of a queue.
#[derive(Clone, Copy, Debug, Default)]
pub struct CondvarQueueConditionFactory;

impl QueueConditionFactory for CondvarQueueConditionFactory {
  fn new_condition(&self) -> Box<dyn QueueCondition> {
    Box::new(CondvarQueueCondition::new())
  }
}
