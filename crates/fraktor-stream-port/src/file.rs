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

//! File channel ports used by the `FileIO` source and sink stages: the opener, the open channel,
//! and the write options.

mod file_channel_opener_port;
mod file_channel_port;
mod file_write_options;

pub use file_channel_opener_port::FileChannelOpenerPort;
pub use file_channel_port::FileChannelPort;
pub use file_write_options::FileWriteOptions;
