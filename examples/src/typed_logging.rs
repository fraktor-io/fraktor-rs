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

//! Actors from Pekko's typed logging documentation.
//!
//! Origin:
//! Apache Pekko v2.0.0
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/LoggingDocExamples.scala`.

mod backend_command;
mod non_ascii_input;

use std::collections::BTreeMap;

pub use backend_command::BackendCommand;
use fraktor_actor_kernel::kernel::actor::supervision::{ActorError, FailureCause};
use fraktor_actor_typed::{
  behavior::{Behavior, Behaviors},
  logging::{LogLevel, LogOptions, LoggerOps},
  props::ActorTags,
};
pub use non_ascii_input::NonAsciiInput;

/// Logger name that [`named_logger_actor`] sets (`#logger-name`).
pub const BACKEND_LOGGER_NAME: &str = "com.myservice.BackendManager";
/// Marker that [`ascii_validator`] attaches to its rejections (`#test-logging-criteria`).
pub const VALIDATION_MARKER: &str = "validation";
/// Tag of the child that [`tagged_parent`] spawns (`#tags`).
pub const PROCESSING_TAG: &str = "processing";

/// Logs each received string at INFO and keeps the same behavior (`#context-log`).
#[must_use]
pub fn logging_actor() -> Behavior<String> {
  Behaviors::receive(|ctx, message: String| {
    ctx.log().info(&format!("Received message: {message}"));
    Behaviors::same()
  })
}

/// Logs under [`BACKEND_LOGGER_NAME`] instead of the actor's own logger name (`#logger-name`).
#[must_use]
pub fn named_logger_actor() -> Behavior<String> {
  Behaviors::setup(|ctx| {
    ctx.set_logger_name(BACKEND_LOGGER_NAME);
    ctx.log().info("Starting up");
    Behaviors::receive(|ctx, message: String| {
      ctx.log().debug(&format!("Received message: {message}"));
      Behaviors::same()
    })
  })
}

/// Fills `{}` placeholders with `info2` (`#info2`) and `info_n` (`#infoN`).
#[must_use]
pub fn placeholder_actor() -> Behavior<String> {
  Behaviors::receive(|ctx, message: String| {
    let name = ctx.self_ref().path().name().to_owned();
    ctx.log().info2("{} received message: {}", &name, &message);
    let prefix: String = message.chars().take(10).collect();
    ctx.log().info_n("{} received message of size {} starting with: {}", &[&name, &message.len(), &prefix]);
    Behaviors::same()
  })
}

/// Logs the identifier of each command it handles.
#[must_use]
pub fn backend_manager() -> Behavior<BackendCommand> {
  Behaviors::receive(|ctx, command: BackendCommand| {
    ctx.log().info(&format!("Handling {}", command.identifier()));
    Behaviors::same()
  })
}

/// Logs every message and signal of [`backend_manager`] at TRACE (`#logMessages`).
#[must_use]
pub fn traced_backend_manager() -> Behavior<BackendCommand> {
  Behaviors::log_messages_with_options(LogOptions::new().with_level(LogLevel::Trace), backend_manager())
}

/// Adds a static `startTime` entry and a per-message `identifier` entry to the MDC of
/// [`backend_manager`] (`#withMdc`).
#[must_use]
pub fn backend_manager_with_mdc(start_time: String) -> Behavior<BackendCommand> {
  let static_mdc = BTreeMap::from([("startTime".to_owned(), start_time)]);
  Behaviors::with_mdc(
    static_mdc,
    |command: &BackendCommand| BTreeMap::from([("identifier".to_owned(), command.identifier().to_owned())]),
    backend_manager(),
  )
}

/// Spawns a child named `MyActor` tagged with [`PROCESSING_TAG`], which logs `Processing started`
/// (`#tags`).
#[must_use]
pub fn tagged_parent() -> Behavior<()> {
  Behaviors::setup(|ctx| {
    let child = Behaviors::setup(|ctx| {
      ctx.log().info("Processing started");
      Behaviors::ignore::<String>()
    });
    drop(ctx.spawn_with_props(child, "MyActor", ActorTags::create(PROCESSING_TAG)));
    Behaviors::empty()
  })
}

/// Rejects strings that are not ASCII with an ERROR whose cause is [`NonAsciiInput`] and whose
/// marker is [`VALIDATION_MARKER`] (`#test-logging-criteria`).
#[must_use]
pub fn ascii_validator() -> Behavior<String> {
  Behaviors::receive(|ctx, message: String| {
    if !message.is_ascii() {
      let text = format!("Message [{message}] was rejected, expecting ascii input");
      let cause = FailureCause::from(ActorError::from(NonAsciiInput::new(message)));
      ctx.log().log(LogLevel::Error, &text, Some(cause), Some(VALIDATION_MARKER));
    }
    Behaviors::same()
  })
}
