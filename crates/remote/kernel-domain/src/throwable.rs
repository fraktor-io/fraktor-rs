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

//! What a failure that arrives from the wire is read as (`ThrowableSupport.scala:68-110`).

mod received_cause;
mod received_class;
mod throwable_verdict;

#[cfg(test)]
#[path = "throwable_test.rs"]
mod tests;

pub use received_cause::ReceivedCause;
pub use received_class::ReceivedClass;
pub use throwable_verdict::ThrowableVerdict;
