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

//! Request message for standalone [`AskPattern::ask`](fraktor_actor_typed_kernel::pattern::AskPattern::ask).

use fraktor_actor_typed_kernel::actor_ref::ActorRef;

use super::CookieJarReply;

/// Request asking [`super::cookie_fabric`] for `count` cookies.
pub struct GiveMeCookies {
  /// Number of cookies requested.
  pub count: i32,
  /// Temporary reply target supplied by `AskPattern::ask`.
  pub reply_to: ActorRef<CookieJarReply>,
}
