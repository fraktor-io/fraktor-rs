// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The logic of both sides of the echo connection (`StreamTcpDocSpec.scala:59-65`).

use std::sync::Arc;

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_kernel::kernel::{
  dsl::{Flow, RunnableGraph, Source},
  error::StreamError,
  flow_control::monitor::{WatchTerminationFlow, WatchTerminationFuture},
  graph_ops::{GraphDsl, GraphFlow},
  io::tcp::{TcpConnectionHandle, TcpConnectionStage},
  traversal::{Keep, NotUsed},
};

use crate::{stream_io_framing_compression::LineParser, stream_io_support::Collector};

type ServerGraph = RunnableGraph<(TcpConnectionHandle, WatchTerminationFuture)>;
type ClientGraph = RunnableGraph<(TcpConnectionHandle, Arc<Collector<String>>)>;

/// The echo flow, and the runnable graphs of the server and the client.
pub struct EchoFlows;

impl EchoFlows {
  /// The longest line that the example's sides accept, in bytes.
  pub const MAXIMUM_FRAME_LENGTH: i32 = 256;

  /// Answers each line with the same line and `!!!`.
  ///
  /// # Errors
  ///
  /// Returns the [`StreamError`] of [`LineParser::lines`].
  pub fn echo() -> Result<Flow<ByteString, ByteString, NotUsed>, StreamError> {
    let answer = Flow::from_function(|line: String| ByteString::from_string(&format!("{line}!!!\n")));
    Ok(LineParser::lines("\n", Self::MAXIMUM_FRAME_LENGTH)?.via(answer))
  }

  /// Joins an accepted connection with [`Self::echo`] (`connection.handleWith(echo)`).
  ///
  /// The future completes with the end of the echo flow. An accepted connection closes both
  /// directions when the echo flow ends, as `halfClose` is `false` by default for `Tcp.bind`.
  ///
  /// # Errors
  ///
  /// Returns a [`StreamError`] when the graph cannot be composed.
  pub fn server() -> Result<ServerGraph, StreamError> {
    let connection = GraphFlow::from_flow_stage(TcpConnectionStage::outbound().with_half_close(false));
    let watch = GraphFlow::from_flow_stage(WatchTerminationFlow::<ByteString>::new());
    let echo = Self::echo()?.graph().clone().via_mat(watch, Keep::right);
    let mut builder = GraphDsl::new();
    let graph = connection.join_mat(echo, Keep::both).add_to(&mut builder).and_then(|((), value)| builder.build(value));
    graph.map(RunnableGraph::from_graph).map_err(|error| StreamError::from_message(format!("{error:?}")))
  }

  /// Sends `chunks` and collects the lines that come back (`outgoingConnection`).
  ///
  /// The connection half-closes after the last chunk, so the answers can still arrive.
  ///
  /// # Errors
  ///
  /// Returns the [`StreamError`] of [`LineParser::lines`].
  pub fn client(chunks: Vec<ByteString>) -> Result<ClientGraph, StreamError> {
    let connection = Flow::from_graph(GraphFlow::from_flow_stage(TcpConnectionStage::outbound()));
    let answers = Source::from_vec(chunks)
      .via_mat(connection, Keep::right)
      .via(LineParser::lines("\n", Self::MAXIMUM_FRAME_LENGTH)?);
    Ok(answers.to_mat(Collector::sink(), Keep::both))
  }
}
