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

//! Generic Aggregator interaction pattern using `ActorContext::set_receive_timeout`
//! and `ActorContext::message_adapter` to collect replies from multiple actors and
//! finish early with partial results on timeout, and a hotel customer that uses it with two
//! hotel protocols.
//!
//! Origin:
//! Apache Pekko v2.0.0
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/Aggregator.scala` (`#behavior`) and
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/AggregatorSpec.scala` (`#usage`).

mod aggregated_quotes;
mod command;
mod hotel_reply;
mod price;
mod quote;
mod request_price;
mod request_quote;

use std::{sync::Arc, time::Duration};

pub use aggregated_quotes::AggregatedQuotes;
pub use command::Command;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
};
pub use hotel_reply::HotelReply;
pub use price::Price;
pub use quote::Quote;
pub use request_price::RequestPrice;
pub use request_quote::RequestQuote;

/// Builds a generic aggregator behavior that invokes `send_requests` with a
/// reply adapter and collects replies until exactly `expected_replies` have
/// arrived or `timeout` elapses with no further messages. It then passes the
/// collected replies to `aggregate_replies`, sends the result to `reply_to`,
/// and stops itself. With `expected_replies == 0` no reply completes the
/// aggregation, so the result is sent on the receive timeout.
///
/// Mirrors Apache Pekko v2.0.0 `Aggregator.apply` (`Aggregator.scala`, `#behavior`).
pub fn aggregator<Reply, Aggregate, SendRequests, AggregateReplies>(
  send_requests: SendRequests,
  expected_replies: usize,
  reply_to: ActorRef<Aggregate>,
  aggregate_replies: AggregateReplies,
  timeout: Duration,
) -> Behavior<Command<Reply>>
where
  Reply: Clone + Send + Sync + 'static,
  Aggregate: Send + Sync + 'static,
  SendRequests: Fn(ActorRef<Reply>) + Send + Sync + 'static,
  AggregateReplies: Fn(Vec<Reply>) -> Aggregate + Send + Sync + 'static,
{
  let aggregate_replies = Arc::new(aggregate_replies);
  Behaviors::setup(move |ctx| {
    ctx.set_receive_timeout(timeout, Command::ReceiveTimeout);
    let reply_adapter = ctx.message_adapter(Command::WrappedReply);
    send_requests(reply_adapter);
    collecting(expected_replies, reply_to.clone(), Arc::clone(&aggregate_replies), Vec::new())
  })
}

fn collecting<Reply, Aggregate, AggregateReplies>(
  expected_replies: usize,
  reply_to: ActorRef<Aggregate>,
  aggregate_replies: Arc<AggregateReplies>,
  replies: Vec<Reply>,
) -> Behavior<Command<Reply>>
where
  Reply: Clone + Send + Sync + 'static,
  Aggregate: Send + Sync + 'static,
  AggregateReplies: Fn(Vec<Reply>) -> Aggregate + Send + Sync + 'static,
{
  Behaviors::receive_message(move |command| match command {
    | Command::WrappedReply(reply) => {
      let mut next_replies = replies.clone();
      next_replies.push(reply);
      if next_replies.len() == expected_replies {
        reply_to.tell(aggregate_replies(next_replies));
        Behaviors::stopped()
      } else {
        collecting(expected_replies, reply_to.clone(), Arc::clone(&aggregate_replies), next_replies)
      }
    },
    | Command::ReceiveTimeout => {
      reply_to.tell(aggregate_replies(replies.clone()));
      Behaviors::stopped()
    },
  })
}

/// Hotel actor that replies to every [`RequestQuote`] with a fixed price [`Quote`].
pub fn hotel(name: impl Into<String>, price: u32) -> Behavior<RequestQuote> {
  let hotel_name = name.into();
  Behaviors::receive_message(move |RequestQuote { reply_to }| {
    reply_to.tell(Quote { hotel: hotel_name.clone(), price });
    Behaviors::same()
  })
}

/// Unresponsive hotel actor that ignores [`RequestQuote`] messages to trigger receive timeouts.
pub fn silent_hotel() -> Behavior<RequestQuote> {
  Behaviors::ignore()
}

/// Sorts collected [`Quote`] values by ascending price and hotel name into [`AggregatedQuotes`].
pub fn aggregate_quotes(mut quotes: Vec<Quote>) -> AggregatedQuotes {
  quotes.sort_by(|left, right| left.price.cmp(&right.price).then_with(|| left.hotel.cmp(&right.hotel)));
  AggregatedQuotes { quotes }
}

/// Hotel actor that replies to every [`RequestPrice`] with a fixed [`Price`].
pub fn price_hotel(name: impl Into<String>, price: u32) -> Behavior<RequestPrice> {
  let hotel_name = name.into();
  Behaviors::receive_message(move |RequestPrice { reply_to }| {
    reply_to.tell(Price { hotel: hotel_name.clone(), price });
    Behaviors::same()
  })
}

/// Converts the replies of both hotel protocols into [`Quote`] values and sorts them like
/// [`aggregate_quotes`].
pub fn quotes_from_replies(replies: Vec<HotelReply>) -> AggregatedQuotes {
  let quotes = replies
    .into_iter()
    .map(|reply| match reply {
      | HotelReply::Quote(quote) => quote,
      | HotelReply::Price(Price { hotel, price }) => Quote { hotel, price },
    })
    .collect();
  aggregate_quotes(quotes)
}

/// Asks a quote hotel and a price hotel through one anonymous [`aggregator`] and logs the cheapest
/// offer as `Best quote: <hotel> at <price>`, or `Best quote: N/A` when no hotel answers within
/// `timeout` (`#usage`).
pub fn hotel_customer(
  quote_hotel: ActorRef<RequestQuote>,
  price_hotel: ActorRef<RequestPrice>,
  timeout: Duration,
) -> Behavior<AggregatedQuotes> {
  Behaviors::setup(move |ctx| {
    let quote_hotel = quote_hotel.clone();
    let price_hotel = price_hotel.clone();
    drop(ctx.spawn_anonymous(aggregator(
      move |reply_to: ActorRef<HotelReply>| {
        quote_hotel.tell(RequestQuote { reply_to: reply_to.narrow() });
        price_hotel.tell(RequestPrice { reply_to: reply_to.narrow() });
      },
      2,
      ctx.self_ref(),
      quotes_from_replies,
      timeout,
    )));
    Behaviors::receive(|ctx, AggregatedQuotes { quotes }| {
      match quotes.first() {
        | Some(Quote { hotel, price }) => ctx.log().info(&format!("Best quote: {hotel} at {price}")),
        | None => ctx.log().info("Best quote: N/A"),
      }
      Behaviors::same()
    })
  })
}
