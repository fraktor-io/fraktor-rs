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

use alloc::sync::Arc;

use fraktor_actor_kernel::kernel::actor::scheduler::Scheduler as ClassicScheduler;

use crate::{
  adapter::ClassicSchedulerOps,
  scheduler::{adapt_classic, Scheduler},
};

impl ClassicSchedulerOps for Arc<dyn ClassicScheduler> {
  fn to_typed(&self) -> Arc<dyn Scheduler> {
    adapt_classic(Arc::clone(self))
  }
}
