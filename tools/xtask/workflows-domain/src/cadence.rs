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

/// Why a scheduled heavy workflow configuration violates Invariant 1 (#2189).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CadenceFault {
  /// A cron expression could not be parsed into a supported weekly schedule.
  UnparseableCron,
  /// The workflow has zero scheduled firings across the entire 7-day week.
  EmptySchedule,
  /// A firing minute is `>= 1440`.
  InvalidMinute,
  /// Firing minutes within a day are not strictly ascending.
  UnsortedOrDuplicate,
  /// Two firings on the same day are closer than `MIN_HEAVY_INTERVAL_MINUTES`, or more than
  /// `MAX_DAILY_SLOTS` firings occur in one day.
  TooFrequent,
  /// The last firing of one day and the first firing of the following day (including Saturday ->
  /// Sunday) are closer than `MIN_HEAVY_INTERVAL_MINUTES`.
  WrapAroundTooClose,
  /// A scheduled workflow reaches a self-hosted runner pool without being classified as a heavy
  /// scheduled workflow.
  UnclassifiedScheduledHeavy,
  /// A workflow other than `heavy-dispatch.yml` dispatches one of the heavy workflows.
  UnauthorizedHeavyDispatch,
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
