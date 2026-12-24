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

//! The executor settings of a dispatcher configuration section
//! (`executor` and its pool sizes in Pekko's `reference.conf` and `Dispatchers.scala`).

mod core_size_source;
mod executor_kind;
mod executor_settings;
mod fixed_pool_size;
mod task_peeking_mode;
mod task_queue_type;

pub use executor_kind::ExecutorKind;
pub use executor_settings::ExecutorSettings;
pub use fixed_pool_size::FixedPoolSize;
pub use task_peeking_mode::TaskPeekingMode;
pub use task_queue_type::TaskQueueType;
