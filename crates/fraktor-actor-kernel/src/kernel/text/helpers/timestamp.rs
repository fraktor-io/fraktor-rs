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
// Scala (https://www.scala-lang.org)
//
// Copyright EPFL and Lightbend, Inc.
//
// Licensed under Apache License 2.0
// (http://www.apache.org/licenses/LICENSE-2.0).
//
// See the NOTICE file distributed with this work for
// additional information regarding copyright ownership.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The local date and time, as in `Helpers.timestamp`.

use alloc::string::String;

use fraktor_actor_port::execution_host;

/// Formats `time`, milliseconds since the Unix epoch, as
/// `MM/dd/yyyy HH:mm:ss.SSS` in the host's time zone.
///
/// Mirrors `Helpers.timestamp`, which formats in `ZoneId.systemDefault()`.
/// The offset is the one the host gives for `time` itself, so a daylight
/// saving change follows the host's zone rules. A host without a time zone
/// writes UTC.
use alloc::format;
pub fn timestamp(time: i64) -> String {
  let offset_millis = i64::from(execution_host().utc_offset_seconds(time).unwrap_or(0)) * 1_000;
  let local = time.saturating_add(offset_millis);
  let days = local.div_euclid(86_400_000);
  let millis_of_day = local.rem_euclid(86_400_000);
  let (year, month, day) = civil_from_days(days);
  format!(
    "{month:02}/{day:02}/{year:04} {:02}:{:02}:{:02}.{:03}",
    millis_of_day / 3_600_000,
    millis_of_day / 60_000 % 60,
    millis_of_day / 1_000 % 60,
    millis_of_day % 1_000,
  )
}

/// Returns the proleptic Gregorian date `days` after 1970-01-01.
fn civil_from_days(days: i64) -> (i64, i64, i64) {
  let shifted = days + 719_468;
  let era = shifted.div_euclid(146_097);
  let day_of_era = shifted.rem_euclid(146_097);
  let year_of_era = (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
  let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
  let month_index = (5 * day_of_year + 2) / 153;
  let day = day_of_year - (153 * month_index + 2) / 5 + 1;
  let month = if month_index < 10 { month_index + 3 } else { month_index - 9 };
  let year = year_of_era + era * 400 + i64::from(month <= 2);
  (year, month, day)
}
