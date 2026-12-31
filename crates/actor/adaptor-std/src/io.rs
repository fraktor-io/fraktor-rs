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

//! The sockets of the operating system behind the I/O extensions.
//!
//! Each selector has one thread, which waits with `kqueue` on an Apple host, with `WSAPoll` on Windows, and with `poll`
//! elsewhere. Before Windows 10 version 2004 `WSAPoll` hides a connect that fails. The thread looks at each connect
//! itself there, at least every 10 seconds.

mod selector;
mod sys;
pub mod tcp;
pub mod udp;
#[cfg(test)]
mod unix_pair_test;
