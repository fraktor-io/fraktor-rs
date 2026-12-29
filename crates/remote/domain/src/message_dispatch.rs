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

//! What becomes of a message from another system (`MessageDispatcher.scala:62-123`).

mod dispatch_action;
mod dispatch_config;
mod dispatch_verdict;
mod message_class;
mod recipient_class;

#[cfg(test)]
#[path = "message_dispatch_test.rs"]
mod tests;

pub use dispatch_action::DispatchAction;
pub use dispatch_config::DispatchConfig;
pub use dispatch_verdict::DispatchVerdict;
pub use message_class::MessageClass;
pub use recipient_class::RecipientClass;
