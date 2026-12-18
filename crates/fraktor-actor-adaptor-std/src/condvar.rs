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

//! The standard library's condition-variable implementations of the waiting
//! ports: the wake signal, the completion signal, the queue condition, and
//! their factories.

mod completion_signal;
mod queue_condition;
mod queue_condition_factory;
mod signal;
mod signal_factory;

pub(crate) use completion_signal::CondvarCompletionSignal;
pub use queue_condition::CondvarQueueCondition;
pub use queue_condition_factory::CondvarQueueConditionFactory;
pub use signal::CondvarSignal;
pub use signal_factory::CondvarSignalFactory;
