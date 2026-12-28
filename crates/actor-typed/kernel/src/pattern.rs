// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2020-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Typed actor messaging patterns.

#[cfg(feature = "blocking-api")]
mod ask_pattern;
mod status_reply;
#[cfg(feature = "blocking-api")]
mod typed_ask_future;
#[cfg(feature = "blocking-api")]
mod typed_status_ask_future;

#[cfg(feature = "blocking-api")]
pub use ask_pattern::AskPattern;
pub use status_reply::StatusReply;
#[cfg(feature = "blocking-api")]
pub use typed_ask_future::TypedAskFuture;
#[cfg(feature = "blocking-api")]
pub use typed_status_ask_future::TypedStatusAskFuture;
