// SPDX-License-Identifier: Apache-2.0
//! Minimum interval invariant for scheduled heavy CI workflows (#2189).

/// Minimum allowed interval (in minutes) between any two scheduled runs of the same heavy workflow.
pub const MIN_HEAVY_INTERVAL_MINUTES: u16 = 180;
/// Slack (in minutes) subtracted by Heavy Dispatch so a 3-hour trigger is not missed by clock
/// jitter.
pub const HEAVY_DISPATCH_SLACK_MINUTES: u16 = 5;
/// Minutes in one UTC day (`0..1440`).
pub const MINUTES_PER_DAY: u16 = 1440;
/// Maximum number of runs that can fit in one UTC day at `MIN_HEAVY_INTERVAL_MINUTES` (`1440 /
/// 180`).
pub const MAX_DAILY_SLOTS: usize = 8;
/// Number of days in a week (`0` = Sunday .. `6` = Saturday).
pub const DAYS_PER_WEEK: usize = 7;

/// Sorted firing minutes (`0..1440`) of one heavy workflow on a single UTC day of the week.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DaySchedule {
  /// Number of populated entries in `minutes` (`0..=MAX_DAILY_SLOTS`).
  pub count:    usize,
  /// Set by the cron parser when a day had more than `MAX_DAILY_SLOTS` distinct firing minutes.
  pub overflow: bool,
  /// Strictly ascending firing minutes in `0..1440`; entries at index `>= count` are unused.
  pub minutes:  [u16; MAX_DAILY_SLOTS],
}

impl DaySchedule {
  /// An empty day with no scheduled runs.
  pub const EMPTY: Self = Self { count: 0, overflow: false, minutes: [0; MAX_DAILY_SLOTS] };
}

/// Union of all cron schedules of one heavy workflow across the 7 days of the week
/// (`0` = Sunday .. `6` = Saturday).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WeekSchedule {
  pub days: [DaySchedule; DAYS_PER_WEEK],
}

/// Why a weekly schedule violates Invariant 1 (#2189).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CadenceFault {
  /// The workflow has zero scheduled firings across the entire 7-day week.
  EmptySchedule,
  /// A firing minute is `>= 1440`.
  InvalidMinute,
  /// Firing minutes within a day are not strictly ascending (including duplicate firings across
  /// multiple crons).
  UnsortedOrDuplicate,
  /// Two firings on the same day are closer than `MIN_HEAVY_INTERVAL_MINUTES`, or more than
  /// `MAX_DAILY_SLOTS` firings occur in one day.
  TooFrequent,
  /// The last firing of one day and the first firing of the following day (including Saturday ->
  /// Sunday) are closer than `MIN_HEAVY_INTERVAL_MINUTES`.
  WrapAroundTooClose,
}

fn check_pair(prev: u16, curr: u16) -> Option<CadenceFault> {
  if curr >= MINUTES_PER_DAY {
    return Some(CadenceFault::InvalidMinute);
  }
  if curr <= prev {
    return Some(CadenceFault::UnsortedOrDuplicate);
  }
  if curr - prev < MIN_HEAVY_INTERVAL_MINUTES {
    return Some(CadenceFault::TooFrequent);
  }
  None
}

fn check_day(day: &DaySchedule) -> Option<CadenceFault> {
  if day.overflow {
    return Some(CadenceFault::TooFrequent);
  }
  if day.count > MAX_DAILY_SLOTS {
    return Some(CadenceFault::TooFrequent);
  }
  if day.count == 0 {
    return None;
  }
  if day.minutes[0] >= MINUTES_PER_DAY {
    return Some(CadenceFault::InvalidMinute);
  }
  if day.count < 2 {
    return None;
  }
  if let Some(f) = check_pair(day.minutes[0], day.minutes[1]) {
    return Some(f);
  }
  if day.count < 3 {
    return None;
  }
  if let Some(f) = check_pair(day.minutes[1], day.minutes[2]) {
    return Some(f);
  }
  if day.count < 4 {
    return None;
  }
  if let Some(f) = check_pair(day.minutes[2], day.minutes[3]) {
    return Some(f);
  }
  if day.count < 5 {
    return None;
  }
  if let Some(f) = check_pair(day.minutes[3], day.minutes[4]) {
    return Some(f);
  }
  if day.count < 6 {
    return None;
  }
  if let Some(f) = check_pair(day.minutes[4], day.minutes[5]) {
    return Some(f);
  }
  if day.count < 7 {
    return None;
  }
  if let Some(f) = check_pair(day.minutes[5], day.minutes[6]) {
    return Some(f);
  }
  if day.count < 8 {
    return None;
  }
  check_pair(day.minutes[6], day.minutes[7])
}

fn check_adjacent_day_gap(today: &DaySchedule, tomorrow: &DaySchedule) -> Option<CadenceFault> {
  if today.count == 0 {
    return None;
  }
  if tomorrow.count == 0 {
    return None;
  }
  if today.count > MAX_DAILY_SLOTS {
    return Some(CadenceFault::TooFrequent);
  }
  let last_today = today.minutes[today.count - 1];
  let first_tomorrow = tomorrow.minutes[0];
  if last_today >= MINUTES_PER_DAY {
    return Some(CadenceFault::InvalidMinute);
  }
  if first_tomorrow >= MINUTES_PER_DAY {
    return Some(CadenceFault::InvalidMinute);
  }
  let gap = (MINUTES_PER_DAY - last_today) + first_tomorrow;
  if gap < MIN_HEAVY_INTERVAL_MINUTES {
    return Some(CadenceFault::WrapAroundTooClose);
  }
  None
}

fn has_any_firing(week: &WeekSchedule) -> bool {
  if week.days[0].count > 0 {
    return true;
  }
  if week.days[1].count > 0 {
    return true;
  }
  if week.days[2].count > 0 {
    return true;
  }
  if week.days[3].count > 0 {
    return true;
  }
  if week.days[4].count > 0 {
    return true;
  }
  if week.days[5].count > 0 {
    return true;
  }
  week.days[6].count > 0
}

fn check_all_days(week: &WeekSchedule) -> Option<CadenceFault> {
  if let Some(f) = check_day(&week.days[0]) {
    return Some(f);
  }
  if let Some(f) = check_day(&week.days[1]) {
    return Some(f);
  }
  if let Some(f) = check_day(&week.days[2]) {
    return Some(f);
  }
  if let Some(f) = check_day(&week.days[3]) {
    return Some(f);
  }
  if let Some(f) = check_day(&week.days[4]) {
    return Some(f);
  }
  if let Some(f) = check_day(&week.days[5]) {
    return Some(f);
  }
  check_day(&week.days[6])
}

fn check_all_cross_day_gaps(week: &WeekSchedule) -> Option<CadenceFault> {
  if let Some(f) = check_adjacent_day_gap(&week.days[0], &week.days[1]) {
    return Some(f);
  }
  if let Some(f) = check_adjacent_day_gap(&week.days[1], &week.days[2]) {
    return Some(f);
  }
  if let Some(f) = check_adjacent_day_gap(&week.days[2], &week.days[3]) {
    return Some(f);
  }
  if let Some(f) = check_adjacent_day_gap(&week.days[3], &week.days[4]) {
    return Some(f);
  }
  if let Some(f) = check_adjacent_day_gap(&week.days[4], &week.days[5]) {
    return Some(f);
  }
  if let Some(f) = check_adjacent_day_gap(&week.days[5], &week.days[6]) {
    return Some(f);
  }
  check_adjacent_day_gap(&week.days[6], &week.days[0])
}

/// Accepts a weekly schedule only when every day has valid, strictly ascending firing times
/// spaced by at least `MIN_HEAVY_INTERVAL_MINUTES` (180), the week has at least one firing, and
/// every adjacent day boundary (including Saturday -> Sunday) is also spaced by at least 180
/// minutes.
pub fn check_week_cadence(week: &WeekSchedule) -> Option<CadenceFault> {
  if let Some(f) = check_all_days(week) {
    return Some(f);
  }
  if !has_any_firing(week) {
    return Some(CadenceFault::EmptySchedule);
  }
  check_all_cross_day_gaps(week)
}

fn parse_u16_strict(raw: &str) -> Option<u16> {
  if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
    return None;
  }
  raw.parse::<u16>().ok()
}

fn parse_cron_item<const N: usize>(
  item: &str,
  min: u16,
  max: u16,
  wrap_seven: bool,
  out: &mut [bool; N],
) -> Option<()> {
  if item.is_empty() {
    return None;
  }
  let (range_part, step) = match item.split_once('/') {
    | Some((left, step_raw)) => {
      let s = parse_u16_strict(step_raw)?;
      if s == 0 {
        return None;
      }
      (left, s)
    },
    | None => (item, 1),
  };
  let (start, end) = if range_part == "*" {
    (min, if wrap_seven { 6 } else { max })
  } else if let Some((lo_raw, hi_raw)) = range_part.split_once('-') {
    let lo = parse_u16_strict(lo_raw)?;
    let hi = parse_u16_strict(hi_raw)?;
    if lo < min || hi > max || lo > hi {
      return None;
    }
    (lo, hi)
  } else {
    if item.contains('/') {
      return None;
    }
    let val = parse_u16_strict(range_part)?;
    if val < min || val > max {
      return None;
    }
    (val, val)
  };
  let mut cur = start;
  while cur <= end {
    let normalized = if wrap_seven && cur == 7 { 0 } else { cur };
    out[usize::from(normalized)] = true;
    match cur.checked_add(step) {
      | Some(next) => cur = next,
      | None => break,
    }
  }
  Some(())
}

fn parse_cron_field<const N: usize>(field: &str, min: u16, max: u16, wrap_seven: bool) -> Option<[bool; N]> {
  if field.is_empty() {
    return None;
  }
  let mut flags = [false; N];
  for item in field.split(',') {
    parse_cron_item(item, min, max, wrap_seven, &mut flags)?;
  }
  if !flags.iter().any(|&v| v) {
    return None;
  }
  Some(flags)
}

/// Parses a slice of 5-field cron expressions (`minute hour * * dow`) into a 7-day `WeekSchedule`.
///
/// Duplicates inside a single cron (`0,0`, `0,7`) collapse to one firing; duplicates across
/// separate crons are preserved in sorted order so `check_week_cadence` rejects them with
/// `CadenceFault::UnsortedOrDuplicate`, and days with more than 8 total firings set
/// `overflow = true` so `check_week_cadence` rejects them with `CadenceFault::TooFrequent`.
pub fn parse_crons_to_week(crons: &[&str]) -> Option<WeekSchedule> {
  let mut days = [DaySchedule::EMPTY; DAYS_PER_WEEK];
  for &cron in crons {
    let mut fields = cron.split_whitespace();
    let f0 = fields.next()?;
    let f1 = fields.next()?;
    let f2 = fields.next()?;
    let f3 = fields.next()?;
    let f4 = fields.next()?;
    if fields.next().is_some() || f2 != "*" || f3 != "*" {
      return None;
    }
    let minutes = parse_cron_field::<60>(f0, 0, 59, false)?;
    let hours = parse_cron_field::<24>(f1, 0, 23, false)?;
    let dows = parse_cron_field::<7>(f4, 0, 7, true)?;
    for (dow, &day_active) in dows.iter().enumerate() {
      if !day_active {
        continue;
      }
      let day = &mut days[dow];
      for (hour, &hour_active) in hours.iter().enumerate() {
        if !hour_active {
          continue;
        }
        for (minute, &min_active) in minutes.iter().enumerate() {
          if !min_active {
            continue;
          }
          if day.overflow {
            continue;
          }
          if day.count >= MAX_DAILY_SLOTS {
            day.overflow = true;
            day.count = MAX_DAILY_SLOTS;
            day.minutes = [0; MAX_DAILY_SLOTS];
          } else {
            day.minutes[day.count] = (hour as u16) * 60 + (minute as u16);
            day.count += 1;
          }
        }
      }
    }
  }
  for day in &mut days {
    if !day.overflow {
      // Insertion sort over at most MAX_DAILY_SLOTS (8) elements.
      for i in 1..day.count {
        let key = day.minutes[i];
        let mut j = i;
        while j > 0 && day.minutes[j - 1] > key {
          day.minutes[j] = day.minutes[j - 1];
          j -= 1;
        }
        day.minutes[j] = key;
      }
    }
  }
  Some(WeekSchedule { days })
}
