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

//! Asking a typed actor about each element of a stream with `ActorFlow`.
//!
//! Teaches:
//! - `ActorFlow::ask` keeps several questions in flight and still emits the replies in the order of the
//!   elements, even when the actor answers the newest question first
//! - `ActorFlow::ask_with_context` carries a value past the actor, which never sees it
//! - `ActorFlow::ask_with_status` unwraps a `StatusReply` and fails the stream with the first error
//! - `ActorFlow::ask_with_status_and_context` with a resuming supervision strategy drops the refused
//!   elements, and the context tells which ones got through
//!
//! The actors and flows live in `fraktor_examples::stream_typed_actor_flow_ask`, so this example and its
//! tests run the same code.
//!
//! Origin:
//! Apache Pekko v2.0.0
//! `stream-typed/src/test/scala/docs/scaladsl/ActorFlowSpec.scala` (`#ask-actor` 36-42 and 155-161, `#ask`
//! 163-175, `askWithContext` 88-98, `askWithStatus` 100-110 and 125-137, `askWithStatusAndContext` 112-123)
//!
//! Run:
//! `cargo run -p fraktor-examples --example stream_typed_actor_flow_ask`

use std::{
  collections::BTreeMap,
  io::{self, Write},
  sync::Arc,
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::timing::timeout::Timeout;
use fraktor_examples::{
  run_example,
  stream_collecting_subscriber::CollectingSubscriber,
  stream_support::TypedActorRunner,
  stream_typed_actor_flow_ask::{
    price_desk, quote_flow, quote_order_flow, reserve_flow, reserve_order_flow, stock_keeper, Numbered, Price,
  },
};
use fraktor_stream_kernel::kernel::{
  attributes::Attributes, dsl::Source, error::StreamError, materializer::StreamMaterializer,
  supervision::SupervisionDecider,
};
use fraktor_stream_typed::StreamTypedBundle;

/// The desk answers after three questions, so the flow must keep three in flight.
const PARALLELISM: i32 = 3;
const BATCH: usize = 3;
/// The actors always answer, so no run waits this long.
const ASK_TIMEOUT: Duration = Duration::from_secs(30);

fn stream_error(error: StreamError) -> io::Error {
  io::Error::other(error.to_string())
}

fn items(names: &[&str]) -> Vec<String> {
  names.iter().map(|&name| name.to_owned()).collect()
}

fn numbered(names: &[&str]) -> Vec<Numbered<String>> {
  items(names).into_iter().zip(1..).collect()
}

/// Runs `source` to its end, prints what the actors reported, and then what the stream emitted.
fn show<T: Clone + Send + 'static>(
  runner: &mut TypedActorRunner,
  streams: &StreamMaterializer,
  out: &mut dyn Write,
  section: &str,
  source: Source<T, impl Send + 'static>,
  describe: impl Fn(T) -> String,
) -> io::Result<()> {
  let replies = CollectingSubscriber::new();
  source.run_with(&replies.sink(), streams).map_err(stream_error)?;
  runner.print(out, section)?;
  replies.request(i64::MAX).map_err(stream_error)?;
  runner.print(out, section)?;
  for reply in replies.items() {
    writeln!(out, "[{section}] stream emits {}", describe(reply))?;
  }
  match replies.end() {
    | None => writeln!(out, "[{section}] stream is running"),
    | Some(Ok(())) => writeln!(out, "[{section}] stream completed"),
    | Some(Err(error)) => writeln!(out, "[{section}] stream failed: {error}"),
  }
}

fn price_text(Price { item, cents }: Price) -> String {
  format!("{item} for {cents} cents")
}

fn ask_the_price_desk(
  runner: &mut TypedActorRunner,
  streams: &StreamMaterializer,
  out: &mut dyn Write,
) -> io::Result<()> {
  let timeout = Timeout::new(ASK_TIMEOUT);
  let desk = runner.spawn(price_desk(BATCH, runner.output()), "price-desk")?;

  let quotes = quote_flow(PARALLELISM, &desk, timeout).map_err(stream_error)?;
  let names = ["pen", "ruler", "ink", "paper", "eraser", "stapler"];
  show(runner, streams, out, "ask", Source::from_vec(items(&names)).via(quotes), price_text)?;

  let quotes = quote_order_flow(PARALLELISM, &desk, timeout).map_err(stream_error)?;
  let orders = Source::from_vec(numbered(&["ink", "pen", "ink"])).via(quotes);
  show(runner, streams, out, "ask-with-context", orders, |(price, order)| {
    format!("order {order}: {}", price_text(price))
  })
}

fn ask_the_stock_keeper(
  runner: &mut TypedActorRunner,
  streams: &StreamMaterializer,
  out: &mut dyn Write,
) -> io::Result<()> {
  let timeout = Timeout::new(ASK_TIMEOUT);
  let stock = || BTreeMap::from([("ink".to_owned(), 1), ("pen".to_owned(), 2)]);
  let wanted = ["pen", "ink", "ink", "pen"];

  let keeper = runner.spawn(stock_keeper(stock()), "stock-keeper")?;
  let reservations = reserve_flow(PARALLELISM, &keeper, timeout).map_err(stream_error)?;
  let confirmations = Source::from_vec(items(&wanted)).via(reservations);
  show(runner, streams, out, "ask-with-status", confirmations, |text| text)?;

  let keeper = runner.spawn(stock_keeper(stock()), "resuming-stock-keeper")?;
  let reservations = reserve_order_flow(PARALLELISM, &keeper, timeout)
    .map_err(stream_error)?
    .with_attributes(Attributes::supervision_strategy(SupervisionDecider::resuming()));
  let confirmations = Source::from_vec(numbered(&wanted)).via(reservations);
  show(runner, streams, out, "ask-with-status-and-context", confirmations, |(text, order)| {
    format!("order {order}: {text}")
  })
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let mut runner = TypedActorRunner::start("ActorFlowAsk", Arc::new(ChannelBoundary::new()))?;
  let materializer = StreamTypedBundle::system_materializer(runner.system()).map_err(io::Error::other)?;
  ask_the_price_desk(&mut runner, materializer.stream_materializer(), out)?;
  ask_the_stock_keeper(&mut runner, materializer.stream_materializer(), out)?;
  materializer.shutdown();
  runner.close()
}

fn main() -> io::Result<()> {
  run_example(run)
}
