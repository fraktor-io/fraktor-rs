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

//! Reply protocol for standalone [`AskPattern::ask`](fraktor_actor_typed_kernel::pattern::AskPattern::ask).

/// Reply sent by [`super::cookie_fabric`] for a [`super::GiveMeCookies`] request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CookieJarReply {
  /// Granted number of cookies.
  Cookies(i32),
  /// Rejection reason when the requested cookie count exceeds the allowed limit.
  InvalidRequest(String),
}
