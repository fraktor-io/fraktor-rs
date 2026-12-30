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

//! Shared protocols and cookie-fabric behaviors for standalone `AskPattern`
//! (`ask` and `ask_with_status`) examples and integration tests.

mod cookie_jar_reply;
mod cookies;
mod give_me_cookies;
mod give_me_cookies_with_status;

pub use cookie_jar_reply::CookieJarReply;
pub use cookies::Cookies;
use fraktor_actor_kernel::kernel::pattern::StatusReply;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors},
};
pub use give_me_cookies::GiveMeCookies;
pub use give_me_cookies_with_status::GiveMeCookiesWithStatus;

/// Threshold at or above which cookie requests are rejected as too large.
pub const TOO_MANY_COOKIES_THRESHOLD: i32 = 5;

/// Rejection message returned when a request asks for [`TOO_MANY_COOKIES_THRESHOLD`] or more cookies.
pub const TOO_MANY_COOKIES_REASON: &str = "Too many cookies.";

/// Creates the cookie-fabric actor used by the standalone `AskPattern::ask` example.
///
/// Requests with `count >= TOO_MANY_COOKIES_THRESHOLD` receive [`CookieJarReply::InvalidRequest`];
/// smaller requests receive [`CookieJarReply::Cookies`].
pub fn cookie_fabric() -> Behavior<GiveMeCookies> {
  Behaviors::receive_message(|message: GiveMeCookies| {
    if message.count >= TOO_MANY_COOKIES_THRESHOLD {
      message.reply_to.tell(CookieJarReply::InvalidRequest(TOO_MANY_COOKIES_REASON.to_owned()));
    } else {
      message.reply_to.tell(CookieJarReply::Cookies(message.count));
    }
    Behaviors::same()
  })
}

/// Creates the cookie-fabric actor used by the standalone `AskPattern::ask_with_status` example.
///
/// Requests with `count >= TOO_MANY_COOKIES_THRESHOLD` receive
/// [`StatusReply::error_message`]; smaller requests receive [`StatusReply::success`] with [`Cookies`].
pub fn cookie_fabric_with_status() -> Behavior<GiveMeCookiesWithStatus> {
  Behaviors::receive_message(|message: GiveMeCookiesWithStatus| {
    if message.count >= TOO_MANY_COOKIES_THRESHOLD {
      message.reply_to.tell(StatusReply::error_message(TOO_MANY_COOKIES_REASON));
    } else {
      message.reply_to.tell(StatusReply::success(Cookies(message.count)));
    }
    Behaviors::same()
  })
}

/// Asks `cookie_fabric` for `count` cookies without wanting the reply (`#ignore-reply`).
///
/// The reply goes to [`ActorSystem::ignore_ref`], which drops it without publishing a dead letter.
pub fn request_cookies_ignoring_reply<M: Send + 'static>(
  cookie_fabric: &ActorRef<GiveMeCookies>,
  system: &ActorSystem<M>,
  count: i32,
) {
  cookie_fabric.tell(GiveMeCookies { count, reply_to: system.ignore_ref() });
}
