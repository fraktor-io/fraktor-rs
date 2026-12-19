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

//! Dave's own message for an ask result in the typed `ActorContext::ask` example.

/// The result of one ask, translated into Dave's protocol.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdaptedResponse {
  /// The request ID captured by the reply mapper, or `None` for the uncorrelated ask.
  pub request_id: Option<u32>,
  /// HAL's reply, or `Request failed` when the ask failed or timed out.
  pub message: &'static str,
}
