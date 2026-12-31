// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! How a name server judged a query.

/// The response code of a DNS message.
///
/// Mirrors `org.apache.pekko.io.dns.internal.ResponseCode`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ResponseCode {
  /// The query was answered.
  Success,
  /// The name server could not read the query.
  FormatError,
  /// The name server had a problem of its own.
  ServerFailure,
  /// The name does not exist.
  NameError,
  /// The name server does not support this kind of query.
  NotImplemented,
  /// The name server refuses to answer.
  Refused,
}
