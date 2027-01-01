// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Actor system termination future and synchronous drain helper.

mod end_on_drop;
mod end_wait;
mod shutdown_job;
mod terminate_and_run;
mod termination_failure;
mod termination_future;

pub(crate) use end_on_drop::finish_handed_over_termination;
pub use termination_failure::TerminationFailure;
pub use termination_future::TerminationFuture;
