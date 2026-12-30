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

//! Actors that answer a stream, and flows that ask them with `ActorFlow`.
//!
//! Origin:
//! Apache Pekko v2.0.0
//! - `stream-typed/src/test/scala/docs/scaladsl/ActorFlowSpec.scala` (`#ask-actor` 36-42 and 155-161,
//!   `#ask` 163-175, `askWithContext` 88-98, `askWithStatus` 100-110 and 125-137,
//!   `askWithStatusAndContext` 112-123)
//! - `stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/ActorFlow.scala`
//!   (`ask` 143-144, `askWithStatus` 160-168, `askWithContext` 182-186, `askWithStatusAndContext` 202-212)

mod price;
mod quote;
mod reserve;

use std::{collections::BTreeSet, mem};

use fraktor_actor_kernel::kernel::pattern::StatusReply;
use fraktor_actor_kernel::kernel::timing::timeout::Timeout;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
};
use fraktor_stream_domain::buffering::HeldBatch;
use fraktor_stream_kernel::kernel::{dsl::Flow, error::StreamError, traversal::NotUsed};
use fraktor_stream_typed_kernel::actor_flow::ActorFlow;
pub use price::Price;
pub use quote::Quote;
pub use reserve::Reserve;

/// A value with the number of the order it belongs to.
pub type Numbered<T> = (T, u32);

const CENTS_PER_LETTER: usize = 25;

/// Waits for `batch` questions and then answers the newest one first.
///
/// It answers in the wrong order on purpose: the stream still emits the replies in the order of its
/// elements. It also never answers a flow that keeps fewer than `batch` questions in flight.
#[must_use]
pub fn price_desk(batch: usize, output: ActorRef<String>) -> Behavior<Quote> {
  Behaviors::setup(move |_ctx| {
    let output = output.clone();
    let nothing = (HeldBatch::new(batch), Vec::new());
    Behaviors::receive_mut_message_with_same(nothing, move |(questions, waiting), quote: Quote| {
      output.tell(format!("desk is asked about {}", quote.item));
      waiting.push(quote);
      *questions = questions.add();
      if questions.is_held() {
        *questions = questions.store();
        answer_newest_first(mem::take(waiting), &output);
      }
    })
  })
}

fn answer_newest_first(waiting: Vec<Quote>, output: &ActorRef<String>) {
  for Quote { item, reply_to } in waiting.into_iter().rev() {
    output.tell(format!("desk answers {item}"));
    let cents = item.len() * CENTS_PER_LETTER;
    reply_to.tell(Price { item, cents });
  }
}

/// Confirms each reservation of an item that is in `stock`, and refuses the others with an error.
#[must_use]
pub fn stock_keeper(stock: BTreeSet<String>) -> Behavior<Reserve> {
  Behaviors::receive_message_with_same(move |Reserve { item, reply_to }| {
    reply_to.tell(if stock.contains(&item) {
      StatusReply::success(format!("{item} is reserved"))
    } else {
      StatusReply::error_message(format!("{item} is sold out"))
    });
  })
}

fn quote(item: String, reply_to: ActorRef<Price>) -> Quote {
  Quote { item, reply_to }
}

fn reserve(item: String, reply_to: ActorRef<StatusReply<String>>) -> Reserve {
  Reserve { item, reply_to }
}

/// Asks `desk` about at most `parallelism` items at once, and emits the prices in the order of the items.
///
/// # Errors
///
/// Returns the [`StreamError`] of [`ActorFlow::ask`], for example when `parallelism` is less than 1.
pub fn quote_flow(
  parallelism: i32,
  desk: &ActorRef<Quote>,
  timeout: Timeout,
) -> Result<Flow<String, Price, NotUsed>, StreamError> {
  ActorFlow::ask(parallelism, desk, timeout, quote).map(Flow::from_graph)
}

/// Like [`quote_flow`], but each item carries an order number that `desk` does not see.
///
/// # Errors
///
/// Returns the [`StreamError`] of [`ActorFlow::ask_with_context`].
pub fn quote_order_flow(
  parallelism: i32,
  desk: &ActorRef<Quote>,
  timeout: Timeout,
) -> Result<Flow<Numbered<String>, Numbered<Price>, NotUsed>, StreamError> {
  ActorFlow::ask_with_context(parallelism, desk, timeout, quote).map(Flow::from_graph)
}

/// Reserves each item at `keeper`, emits the confirmations, and fails with the first refusal.
///
/// # Errors
///
/// Returns the [`StreamError`] of [`ActorFlow::ask_with_status`].
pub fn reserve_flow(
  parallelism: i32,
  keeper: &ActorRef<Reserve>,
  timeout: Timeout,
) -> Result<Flow<String, String, NotUsed>, StreamError> {
  ActorFlow::ask_with_status(parallelism, keeper, timeout, reserve).map(Flow::from_graph)
}

/// Like [`reserve_flow`], but each item carries an order number that `keeper` does not see.
///
/// # Errors
///
/// Returns the [`StreamError`] of [`ActorFlow::ask_with_status_and_context`].
pub fn reserve_order_flow(
  parallelism: i32,
  keeper: &ActorRef<Reserve>,
  timeout: Timeout,
) -> Result<Flow<Numbered<String>, Numbered<String>, NotUsed>, StreamError> {
  ActorFlow::ask_with_status_and_context(parallelism, keeper, timeout, reserve).map(Flow::from_graph)
}
