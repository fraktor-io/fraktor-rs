// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Views of a typed actor's context whose message type is erased.

mod actor_context;
mod context_view;
mod timer_scheduler_view;

pub use actor_context::ErasedActorContext;
pub(crate) use context_view::ErasedContextView;
#[doc(hidden)]
pub use context_view::RewrapBehaviorFn;
pub(crate) use timer_scheduler_view::ErasedTimerSchedulerView;
