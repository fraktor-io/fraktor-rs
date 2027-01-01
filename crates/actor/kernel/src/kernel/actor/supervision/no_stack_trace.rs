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

//! The mark of an error whose stack trace no logger prints.

/// An error that is logged without a stack trace.
///
/// Mirrors `scala.util.control.NoStackTrace`, which an application mixes into
/// an exception of its own (`LoggerSpec.scala:331`, `TestException.scala:21`). A
/// logger then writes the class and the message of the error on the line of the
/// event, and nothing below it (`Logging.scala:1167`).
///
/// Rust cannot ask a value of an unknown type whether it implements a trait. So
/// the error keeps the mark when
/// [`ActorError::no_stack_trace`](super::ActorError::no_stack_trace) or
/// [`ActorError::custom_no_stack_trace`](super::ActorError::custom_no_stack_trace)
/// makes the failure. The `?` operator, `ActorError::from` and a panic with the
/// bare error do not see the mark, and the error is logged with a stack trace. The
/// `NoStackTrace` errors that the kernel itself gives to an actor, such as a
/// [`StashOverflowError`](crate::kernel::actor::error::StashOverflowError), are known
/// without the mark, except in a panic with the bare error.
pub trait NoStackTrace {}
