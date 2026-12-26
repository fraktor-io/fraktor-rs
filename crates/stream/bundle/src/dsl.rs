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

//! User entry points for framing, compression and IO (`scaladsl/Framing.scala`,
//! `scaladsl/JsonFraming.scala`, `scaladsl/Compression.scala`, `scaladsl/FileIO.scala`,
//! `scaladsl/StreamConverters.scala`).

mod compression;
mod file_io;
mod framing;
mod input_stream;
mod input_stream_sink;
mod json_framing;
mod output_stream;
mod output_stream_source;
mod stream_converters;

pub use compression::Compression;
pub use file_io::FileIO;
pub use framing::Framing;
pub use input_stream::InputStream;
pub use input_stream_sink::InputStreamSink;
pub use json_framing::JsonFraming;
pub use output_stream::OutputStream;
pub use output_stream_source::OutputStreamSource;
pub use stream_converters::StreamConverters;
