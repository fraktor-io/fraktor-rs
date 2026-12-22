// SPDX-License-Identifier: Apache-2.0
//! Real-path `quint-connect` MBT replay of `tools/xtask/specs/week_cadence.qnt` (#2189).
//!
//! Steps through `CASES` in lockstep with the Quint trace, running each cron list through the
//! production `workflows_domain::cadence::parse_crons_to_week` -> `check_week_cadence` pipeline
//! and asserting that `View { index, case_name, crons, result }` matches the Quint state at every
//! step.

use std::{cell::RefCell, rc::Rc};

use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;
use workflows_domain::cadence::{check_week_cadence, parse_crons_to_week, CadenceFault, DaySchedule, WeekSchedule};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fault {
  /// Drops Sunday's schedule when checking wrap-around so Sat->Sun 179m is wrongly accepted.
  IgnoreSatSunWrap,
  /// Collapses duplicate minutes across separate crons before domain validation.
  CollapseCrossCronDuplicates,
  /// Shifts the second firing of a 179-minute same-day gap by +1 minute so 179m is accepted.
  Accept179MinuteGap,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct View {
  index:     usize,
  case_name: String,
  crons:     Vec<String>,
  result:    String,
}

const CASES: [(&str, &[&str]); 17] = [
  ("ci-current", &["17 0,6,9,12,15,18,21 * * *", "17 3 * * *"]),
  ("lean-current", &["57 */3 * * *"]),
  ("quint-current", &["37 18 * * 6", "37 */3 * * 0-5", "37 0,3,6,9,12,15,21 * * 6"]),
  ("hourly", &["17 * * * *"]),
  ("cross-cron-dup", &["17 0,3,9,15,21 * * *", "17 3 * * *"]),
  ("same-day-179", &["0 0 * * 1", "59 2 * * 1"]),
  ("same-day-180", &["0 0 * * 1", "0 3 * * 1"]),
  ("cross-day-179", &["0 22 * * 1", "59 0 * * 2"]),
  ("cross-day-180", &["0 22 * * 1", "0 1 * * 2"]),
  ("sat-sun-179", &["0 22 * * 6", "59 0 * * 0"]),
  ("sat-sun-180", &["0 22 * * 6", "0 1 * * 0"]),
  ("empty-week", &[]),
  ("dom-specified", &["17 3 1 * *"]),
  ("month-specified", &["17 3 * 1 *"]),
  ("dow-0-and-7-single", &["0 12 * * 0,7"]),
  ("dow-0-and-7-separate", &["0 12 * * 0", "0 12 * * 7"]),
  ("minute-sensitive-121", &["59 0 * * 1", "0 3 * * 1"]),
];

struct Replay {
  next_index:   usize,
  observations: Rc<RefCell<Vec<View>>>,
  fault:        Option<Fault>,
}

fn fault_label(fault: Option<CadenceFault>) -> &'static str {
  match fault {
    | None => "accepted",
    | Some(CadenceFault::EmptySchedule) => "empty",
    | Some(CadenceFault::InvalidMinute) => "invalid_minute",
    | Some(CadenceFault::UnsortedOrDuplicate) => "duplicate",
    | Some(CadenceFault::TooFrequent) => "too_frequent",
    | Some(CadenceFault::WrapAroundTooClose) => "wrap_too_close",
  }
}

fn evaluate_production(crons: &[String], fault: Option<Fault>) -> String {
  let refs: Vec<&str> = crons.iter().map(String::as_str).collect();
  let Some(mut week) = parse_crons_to_week(&refs) else {
    return "unparseable".to_owned();
  };
  match fault {
    | None => {},
    | Some(Fault::IgnoreSatSunWrap) => {
      // Simulate dropping Saturday -> Sunday wrap-around check by clearing Sunday when Saturday
      // has a late firing and Sunday has an early firing.
      if week.days[6].count > 0 && week.days[0].count > 0 && week.days[1].count == 0 {
        week.days[0] = DaySchedule::EMPTY;
      }
    },
    | Some(Fault::CollapseCrossCronDuplicates) => {
      for day in &mut week.days {
        if day.overflow || day.count <= 1 {
          continue;
        }
        let mut unique = [0u16; 8];
        let mut n = 0usize;
        for &m in day.minutes.iter().take(day.count) {
          if n == 0 || unique[n - 1] != m {
            unique[n] = m;
            n += 1;
          }
        }
        day.count = n;
        day.minutes = unique;
      }
    },
    | Some(Fault::Accept179MinuteGap) => {
      for day in &mut week.days {
        if !day.overflow && day.count == 2 && day.minutes[1].saturating_sub(day.minutes[0]) == 179 {
          day.minutes[1] += 1;
        }
      }
    },
  }
  let week_ref: &WeekSchedule = &week;
  fault_label(check_week_cadence(week_ref)).to_owned()
}

impl State<Replay> for View {
  fn from_driver(driver: &Replay) -> Result<Self> {
    Ok(driver.observations.borrow().last().unwrap().clone())
  }
}

impl Driver for Replay {
  type State = View;

  fn step(&mut self, _step: &Step) -> Result<()> {
    let index = self.next_index % CASES.len();
    self.next_index += 1;
    let (case_name, cron_strs) = CASES[index];
    let crons: Vec<String> = cron_strs.iter().map(|s| (*s).to_owned()).collect();
    let actual_result = evaluate_production(&crons, self.fault);
    let view = View { index, case_name: case_name.to_owned(), crons, result: actual_result };
    self.observations.borrow_mut().push(view);
    Ok(())
  }
}

fn replay(fault: Option<Fault>) -> (Result<()>, Rc<RefCell<Vec<View>>>) {
  let driver = Replay { next_index: 0, observations: Rc::default(), fault };
  let observations = Rc::clone(&driver.observations);
  let result = run_test(driver, Config {
    test_name:  format!("week cadence {fault:?}"),
    gen_config: RunConfig {
      spec:        "specs/week_cadence.qnt".into(),
      main:        None,
      init:        None,
      step:        None,
      max_samples: Some(1),
      max_steps:   Some(16),
      seed:        "0x2189".into(),
    },
  });
  (result, observations)
}

#[test]
fn replays_week_cadence_cases() {
  let (result, observations) = replay(None);
  result.unwrap();
  let observations = observations.borrow();
  assert_eq!(observations.len(), CASES.len(), "all {} week_cadence cases must be replayed", CASES.len());
  assert_eq!(observations[0].case_name, "ci-current");
  assert_eq!(observations[0].result, "accepted");
  assert_eq!(observations[9].case_name, "sat-sun-179");
  assert_eq!(observations[9].result, "wrap_too_close");
  assert_eq!(observations[15].case_name, "dow-0-and-7-separate");
  assert_eq!(observations[15].result, "duplicate");
  assert_eq!(observations[16].case_name, "minute-sensitive-121");
  assert_eq!(observations[16].result, "too_frequent");
}

#[test]
fn rejects_ignoring_sat_to_sun_wrap_around() {
  let (result, observations) = replay(Some(Fault::IgnoreSatSunWrap));
  let error = result.expect_err("step 9 sat-sun-179 must detect ignored Saturday -> Sunday wrap-around");
  assert!(error.to_string().contains("State invariant failed"), "step 9 sat-sun-179 result divergence: {error:#}");
  let observations = observations.borrow();
  assert_eq!(observations.len(), 10, "first divergence must occur at step 9 (sat-sun-179)");
  let view = &observations[9];
  assert_eq!(view.case_name, "sat-sun-179", "step 9 action case_name");
  assert_eq!(view.result, "accepted", "mutant accepted sat-sun-179 instead of wrap_too_close");
}

#[test]
fn rejects_collapsing_cross_cron_duplicates() {
  let (result, observations) = replay(Some(Fault::CollapseCrossCronDuplicates));
  let error = result.expect_err("step 4 cross-cron-dup must detect collapsed cross-cron duplicate");
  assert!(error.to_string().contains("State invariant failed"), "step 4 cross-cron-dup result divergence: {error:#}");
  let observations = observations.borrow();
  assert_eq!(observations.len(), 5, "first divergence must occur at step 4 (cross-cron-dup)");
  let view = &observations[4];
  assert_eq!(view.case_name, "cross-cron-dup", "step 4 action case_name");
  assert_eq!(view.result, "accepted", "mutant accepted cross-cron-dup instead of duplicate");
}

#[test]
fn rejects_accepting_179_minute_gap() {
  let (result, observations) = replay(Some(Fault::Accept179MinuteGap));
  let error = result.expect_err("step 5 same-day-179 must detect accepted 179-minute gap");
  assert!(error.to_string().contains("State invariant failed"), "step 5 same-day-179 result divergence: {error:#}");
  let observations = observations.borrow();
  assert_eq!(observations.len(), 6, "first divergence must occur at step 5 (same-day-179)");
  let view = &observations[5];
  assert_eq!(view.case_name, "same-day-179", "step 5 action case_name");
  assert_eq!(view.result, "accepted", "mutant accepted same-day-179 instead of too_frequent");
}
