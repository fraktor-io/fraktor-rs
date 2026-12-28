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

//! What a typed system puts around the behavior of its guardian.
//!
//! Mirrors `GuardianStartupBehavior.scala` of
//! `org.apache.pekko.actor.typed.internal.adapter`.

mod guardian_start;
mod guardian_startup_behavior;
mod guardian_stop_interceptor;

pub(crate) use guardian_start::GuardianStart;
pub(crate) use guardian_startup_behavior::GuardianStartupBehavior;
pub(crate) use guardian_stop_interceptor::GuardianStopInterceptor;
