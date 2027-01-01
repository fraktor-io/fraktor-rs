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

//! The executor that runs the mailboxes of a dispatcher on Tokio.

mod drop_one_by_one;
#[cfg(test)]
mod drop_one_by_one_mbt_test;
mod lookout;
mod run_queue;
mod runtime_watch;
mod thread_starter;
mod tokio_dispatcher_executor;
mod tokio_dispatcher_executor_factory;
mod worker;

pub use tokio_dispatcher_executor_factory::TokioDispatcherExecutorFactory;
