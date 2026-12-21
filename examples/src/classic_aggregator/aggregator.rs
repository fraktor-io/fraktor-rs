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

//! Collect replies until the expected count or receive timeout.

use std::{mem, time::Duration};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::receive_timeout::ReceiveTimeout;
use fraktor_actor_kernel::kernel::actor::receive_timeout::ReceiveTimeoutSetting;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::message::Message;

use super::{AggregatedQuotes, Quote, RequestQuote};

/// A short-lived actor that sends a single aggregate to the caller.
pub struct Aggregator<Reply, Aggregate> {
  send_requests: Box<dyn Fn(ActorRef) + Send>,
  expected: usize,
  reply_to: ActorRef,
  aggregate: fn(Vec<Reply>) -> Aggregate,
  timeout: Duration,
  replies: Vec<Reply>,
}

impl<Reply, Aggregate> Aggregator<Reply, Aggregate> {
  /// Dispatch requests using this actor as the reply address. Each reply restarts the idle timeout.
  /// The count is checked after appending, so an expected count of zero waits for the timeout.
  pub fn new(
    send_requests: impl Fn(ActorRef) + Send + 'static,
    expected: usize,
    reply_to: ActorRef,
    aggregate: fn(Vec<Reply>) -> Aggregate,
    timeout: Duration,
  ) -> Self {
    Self { send_requests: Box::new(send_requests), expected, reply_to, aggregate, timeout, replies: Vec::new() }
  }
}

impl Aggregator<Quote, AggregatedQuotes> {
  /// Request a quote from each hotel and return the available quotes in price order.
  pub fn hotels(hotels: [ActorRef; 2], reply_to: ActorRef, timeout: Duration) -> Self {
    let expected = hotels.len();
    Self::new(
      move |collector| {
        for hotel in &hotels {
          hotel.tell(RequestQuote, collector.clone());
        }
      },
      expected,
      reply_to,
      AggregatedQuotes::by_price,
      timeout,
    )
  }
}

impl<Reply, Aggregate> Actor for Aggregator<Reply, Aggregate>
where
  Reply: Clone + Send + Sync + 'static,
  Aggregate: Send + Sync + 'static,
{
  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    ctx.set_receive_timeout(ReceiveTimeoutSetting::Finite(self.timeout));
    (self.send_requests)(ctx.self_ref());
    Ok(())
  }

  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<ReceiveTimeout>().is_none() {
      let Some(reply) = message.downcast_ref::<Reply>() else { return Ok(()) };
      self.replies.push(reply.clone());
      if self.replies.len() != self.expected {
        return Ok(());
      }
    }
    let result = (self.aggregate)(mem::take(&mut self.replies));
    ctx.tell(&self.reply_to, result);
    let collector = ctx.self_ref();
    ctx.stop(&collector);
    Ok(())
  }
}
