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

//! Rust compile-time alternative for `ActorSourceSinkCompileTest.java` (#258).

extern crate fraktor_actor;

use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_stream_kernel::kernel::{
  actor_interop::CompletionStrategy,
  dsl::{Sink, Source},
  error::StreamError,
  operators::OverflowStrategy,
  traversal::NotUsed,
};
use fraktor_stream_typed_kernel::{actor_sink::ActorSink, actor_source::ActorSource};

#[derive(Clone)]
enum Protocol {
  Init,
  Msg,
  Complete,
  Failure(StreamError),
}

fn is_sink<T>(_: Sink<T, NotUsed>) {}
fn is_src<T>(_: Source<T, ActorRef<T>>) {}

#[allow(dead_code, reason = "compile-only type-binding verification mirroring ActorSourceSinkCompileTest.java")]
fn verify(s: ActorRef<String>, p: ActorRef<Protocol>, ack: ActorRef<String>) {
  let on_fs: fn(StreamError) -> String = |e| format!("FAILED: {e}");
  let ad: fn(ActorRef<String>, String) -> Protocol = |_, _| Protocol::Msg;
  let init: fn(ActorRef<String>) -> Protocol = |_| Protocol::Init;
  let on_fp: fn(StreamError) -> Protocol = Protocol::Failure;
  let c: fn(&String) -> bool = |m| m == "complete";
  let bc: fn(&String) -> Option<CompletionStrategy> = |_| None;
  let f: fn(&String) -> Option<StreamError> = |_| None;
  let pf = |m: &Protocol| if let Protocol::Failure(e) = m { Some(e.clone()) } else { None };
  is_sink::<String>(ActorSink::actor_ref(s, "DONE".into(), on_fs));
  is_sink::<String>(ActorSink::actor_ref_with_backpressure(
    p.clone(),
    ad,
    init,
    Some("ACK".into()),
    Protocol::Complete,
    on_fp,
  ));
  is_sink::<String>(ActorSink::actor_ref_with_backpressure(p, ad, init, None, Protocol::Complete, on_fp));
  is_src::<String>(ActorSource::actor_ref(c, f, 10, OverflowStrategy::DropBuffer));
  is_src::<Protocol>(ActorSource::actor_ref::<Protocol>(|_| false, pf, 10, OverflowStrategy::DropBuffer));
  is_src::<String>(ActorSource::actor_ref_with_backpressure(ack, "ACK".into(), bc, f));
}

#[test]
fn actor_source_sink_compile_bindings_typecheck() {
  let _ = verify as fn(ActorRef<String>, ActorRef<Protocol>, ActorRef<String>);
}
