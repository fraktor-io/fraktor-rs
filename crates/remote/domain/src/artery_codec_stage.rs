// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Routing decisions of the parallel inbound Artery stream.

#[cfg(test)]
#[path = "artery_codec_stage_test.rs"]
mod tests;

mod encode_failure;
mod encode_failure_action;
mod inbound_lane_partition;
mod lane_duplication_plan;
mod recipient_retry;
mod recipient_retry_action;

pub use encode_failure::on_encode_failure;
pub use encode_failure_action::EncodeFailureAction;
pub use inbound_lane_partition::partition_inbound_lane;
pub use lane_duplication_plan::duplication_count;
pub use recipient_retry::{
  forgets_banned_recipients, on_decoded_recipient, on_retried_recipient, BANNED_RECIPIENT_CAPACITY,
  RECIPIENT_RETRY_ATTEMPTS, RECIPIENT_RETRY_INTERVAL_MILLIS,
};
pub use recipient_retry_action::RecipientRetryAction;
