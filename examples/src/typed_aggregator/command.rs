// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Internal message protocol handled by the generic [`super::aggregator`] actor.

/// Messages accepted by [`super::aggregator`], combining adapted replies and receive timeouts.
#[derive(Clone)]
pub enum Command<R> {
  /// Delivered by `ActorContext::set_receive_timeout` when expected replies do not arrive in time.
  ReceiveTimeout,
  /// Reply adapted from the `ActorRef<R>` passed into `send_requests`.
  WrappedReply(R),
}
