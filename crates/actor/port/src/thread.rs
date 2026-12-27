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

//! The ports through which an actor system starts threads.

mod new_thread;
mod no_thread;
mod thread_factory;
mod thread_numbers;
mod thread_spawner;

pub use new_thread::NewThread;
pub use no_thread::NoThread;
pub use thread_factory::ThreadFactory;
pub use thread_numbers::ThreadNumbers;
pub use thread_spawner::ThreadSpawner;
