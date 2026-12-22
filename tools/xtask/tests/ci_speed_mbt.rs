// SPDX-License-Identifier: Apache-2.0
//! Replays `tools/xtask/specs/ci_speed.qnt` through `judge` and `step` of `ci-speed-domain` (#2269).
//!
//! The positive tests replay the named runs and 100 random traces. Each negative control wraps the
//! real functions in one fault, replays one named run, and compares the state at the step the replay
//! stops with the state the faultless replay reached there.

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  path::Path,
  rc::Rc,
};

use ci_speed_domain::{
  comparison::{judge, Evidence, MedianRise, PairCount, Reading, SampleCount, Verdict},
  watch::{
    step, Action, Event, Generation, Metric, Notice, NoticeId, OpenNotice, Reported, RunCount, Streak, Track,
    WatchState,
  },
};
use quint_connect::{
  runner::{run_test, Config, RunConfig, TestConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;

const RUNS: [&str; 5] = ["judgeTest", "lifecycleTest", "brokenStreakTest", "rebaselineTest", "staleAckTest"];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fault {
  /// A second look at the same records counts as a second verdict.
  RecountsSameRecords,
  /// Closing the notice also replaces the baseline.
  CloseReplacesBaseline,
  /// The second metric opens a notice of its own.
  OpensSecondNotice,
  /// A restart forgets the notice that was not acknowledged.
  LosesNoticeOnRestart,
  /// Unreadable records end the streak.
  UnreadableEndsStreak,
  /// A counted verdict other than `Slower` leaves the streak.
  KeepsStreakAfterOtherVerdict,
  /// A metric confirmed again is added to the notice that already reports it.
  ReportsMetricTwice,
  /// A window one run short is judged as if it were full.
  JudgesShortWindow,
  /// An acknowledgement is matched by the number of the notice alone.
  AcksByNumberAlone,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SpecReading {
  readable: bool,
  baseline: u8,
  latest: u8,
  slower_pairs: u16,
  within_pairs: u16,
  median_at_limit: bool,
}

impl SpecReading {
  fn into_domain(self) -> Reading {
    if !self.readable {
      return Reading::Unreadable;
    }
    Reading::Read(Evidence {
      baseline: SampleCount::new(self.baseline).expect("at most 30 baseline runs"),
      latest: SampleCount::new(self.latest).expect("at most 30 latest runs"),
      slower_pairs: PairCount::new(self.slower_pairs).expect("at most 1800 doubled pairs"),
      within_pairs: PairCount::new(self.within_pairs).expect("at most 1800 doubled pairs"),
      median_rise: if self.median_at_limit { MedianRise::AtLeastLimit } else { MedianRise::BelowLimit },
    })
  }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct TrackView {
  streak: String,
  counted_at: i64,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct NoticeView {
  stage: String,
  id: u32,
  metrics: BTreeSet<String>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct WatchView {
  mq: TrackView,
  pr: TrackView,
  notice: NoticeView,
  baseline: u32,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct View {
  watch: WatchView,
  effect: String,
  verdict: String,
}

impl View {
  fn fields(&self) -> BTreeMap<&'static str, String> {
    let WatchView { mq, pr, notice, baseline } = &self.watch;
    BTreeMap::from([
      ("mq.streak", mq.streak.clone()),
      ("mq.countedAt", mq.counted_at.to_string()),
      ("pr.streak", pr.streak.clone()),
      ("pr.countedAt", pr.counted_at.to_string()),
      ("notice.stage", notice.stage.clone()),
      ("notice.id", notice.id.to_string()),
      ("notice.metrics", notice.metrics.iter().cloned().collect::<Vec<_>>().join("+")),
      ("baseline", baseline.to_string()),
      ("effect", self.effect.clone()),
      ("verdict", self.verdict.clone()),
    ])
  }
}

fn track_view(track: Track) -> TrackView {
  let streak = match track.streak {
    | Streak::Clear => "clear",
    | Streak::SeenOnce => "once",
    | Streak::Confirmed => "confirmed",
  };
  TrackView { streak: streak.into(), counted_at: track.counted_at.map_or(-1, |total| i64::from(total.0)) }
}

fn notice_view(notice: Notice) -> NoticeView {
  let (stage, id, metrics): (_, _, &[&str]) = match notice {
    | Notice::None { last } => ("none", last, &[]),
    | Notice::Pending(open) => ("pending", open.id, reported_view(open.metrics)),
    | Notice::Sent(open) => ("sent", open.id, reported_view(open.metrics)),
  };
  NoticeView { stage: stage.into(), id: id.0, metrics: metrics.iter().map(|&metric| metric.into()).collect() }
}

fn reported_view(metrics: Reported) -> &'static [&'static str] {
  match metrics {
    | Reported::MergeQueue => &["mq"],
    | Reported::PullRequest => &["pr"],
    | Reported::Both => &["mq", "pr"],
  }
}

fn reported(metrics: &BTreeSet<String>) -> Reported {
  match (metrics.contains("mq"), metrics.contains("pr")) {
    | (true, true) => Reported::Both,
    | (true, false) => Reported::MergeQueue,
    | (false, true) => Reported::PullRequest,
    | (false, false) => panic!("a message lists a metric"),
  }
}

fn effect_view(action: Action) -> &'static str {
  match action {
    | Action::Nothing => "nothing",
    | Action::Open => "open",
    | Action::Append => "append",
    | Action::Resend => "resend",
  }
}

fn verdict_view(verdict: Verdict) -> &'static str {
  match verdict {
    | Verdict::Unreadable => "unreadable",
    | Verdict::Insufficient => "insufficient",
    | Verdict::Inconclusive => "inconclusive",
    | Verdict::WithinMargin => "within",
    | Verdict::Slower => "slower",
  }
}

fn track_of(state: &mut WatchState, metric: Metric) -> &mut Track {
  match metric {
    | Metric::MergeQueue => &mut state.mq,
    | Metric::PullRequest => &mut state.pr,
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Observation {
  event: String,
  view: View,
}

struct Replay {
  fault: Option<Fault>,
  state: WatchState,
  action: Action,
  verdict: Option<Verdict>,
  log: Rc<RefCell<Vec<Observation>>>,
}

impl Replay {
  fn view(&self) -> View {
    View {
      watch: WatchView {
        mq: track_view(self.state.mq),
        pr: track_view(self.state.pr),
        notice: notice_view(self.state.notice),
        baseline: self.state.baseline.0,
      },
      effect: effect_view(self.action).into(),
      verdict: self.verdict.map_or("none", verdict_view).into(),
    }
  }

  fn judge(&self, reading: Reading) -> Verdict {
    match reading {
      | Reading::Read(evidence) if self.fault == Some(Fault::JudgesShortWindow) => {
        let full = SampleCount::new(SampleCount::FULL).expect("a full side");
        judge(Reading::Read(Evidence { baseline: full, latest: full, ..evidence }))
      },
      | _ => judge(reading),
    }
  }

  fn look(&mut self, metric: Metric, total: RunCount, reading: Reading) {
    let verdict = self.judge(reading);
    self.verdict = Some(verdict);
    if self.fault == Some(Fault::RecountsSameRecords) {
      track_of(&mut self.state, metric).counted_at = None;
    }
    let before = *track_of(&mut self.state, metric);
    self.apply(Event::Looked { metric, total, verdict });
    let after = track_of(&mut self.state, metric);
    match (self.fault, verdict) {
      | (Some(Fault::UnreadableEndsStreak), Verdict::Unreadable) => after.streak = Streak::Clear,
      | (Some(Fault::KeepsStreakAfterOtherVerdict), Verdict::Inconclusive | Verdict::WithinMargin) => {
        after.streak = before.streak;
      },
      | (Some(Fault::OpensSecondNotice), _) if self.action == Action::Append => {
        let metrics = if metric == Metric::MergeQueue { Reported::MergeQueue } else { Reported::PullRequest };
        self.action = Action::Open;
        self.state.notice = Notice::Pending(OpenNotice { id: NoticeId(2), metrics });
      },
      | (Some(Fault::ReportsMetricTwice), _)
        if before.streak == Streak::SeenOnce && after.streak == Streak::Confirmed =>
      {
        if let Notice::Sent(open) = self.state.notice {
          self.action = Action::Append;
          self.state.notice = Notice::Pending(open);
        }
      },
      | _ => {},
    }
  }

  fn apply(&mut self, event: Event) {
    (self.state, self.action) = step(self.state, event);
    if self.fault == Some(Fault::CloseReplacesBaseline) && matches!(event, Event::Closed(_)) {
      self.state.baseline = Generation(self.state.baseline.0 + 1);
    }
  }

  fn acknowledge(&mut self, sent: OpenNotice) {
    let sent = match (self.fault, self.state.notice) {
      | (Some(Fault::AcksByNumberAlone), Notice::Pending(open)) if open.id == sent.id => open,
      | _ => sent,
    };
    self.apply(Event::Acked(sent));
  }

  fn interrupt(&mut self) {
    self.action = Action::Nothing;
    if let (Some(Fault::LosesNoticeOnRestart), Notice::Pending(open)) = (self.fault, self.state.notice) {
      self.state.notice = Notice::None { last: open.id };
    }
  }
}

impl Driver for Replay {
  type State = View;

  fn config() -> quint_connect::Config {
    quint_connect::Config { nondet: &["event"], ..Default::default() }
  }

  fn step(&mut self, step: &Step) -> Result<()> {
    let picked = |name: &str| step.nondet_picks.get(name).unwrap_or_else(|| panic!("the event has {name}")).clone();
    self.verdict = None;
    match step.action_taken.as_str() {
      | "Started" => (self.state, self.action) = (WatchState::NEW, Action::Nothing),
      | "Looked" => {
        let metric = match String::deserialize(picked("metric"))?.as_str() {
          | "mq" => Metric::MergeQueue,
          | "pr" => Metric::PullRequest,
          | other => panic!("unknown metric {other}"),
        };
        let total = RunCount(u32::deserialize(picked("total"))?);
        self.look(metric, total, SpecReading::deserialize(picked("reading"))?.into_domain());
      },
      | "Acked" => {
        let id = NoticeId(u32::deserialize(picked("id"))?);
        let listed = BTreeSet::<String>::deserialize(picked("metrics"))?;
        self.acknowledge(OpenNotice { id, metrics: reported(&listed) });
      },
      | "Closed" => self.apply(Event::Closed(NoticeId(u32::deserialize(picked("id"))?))),
      | "Rebaselined" => self.apply(Event::Rebaselined),
      | "Interrupted" => self.interrupt(),
      | other => panic!("unknown event {other}"),
    }
    self.log.borrow_mut().push(Observation { event: step.action_taken.clone(), view: self.view() });
    Ok(())
  }
}

impl State<Replay> for View {
  fn from_driver(driver: &Replay) -> Result<Self> {
    Ok(driver.view())
  }
}

fn spec() -> String {
  Path::new(env!("CARGO_MANIFEST_DIR")).join("specs/ci_speed.qnt").to_string_lossy().into_owned()
}

fn driver(fault: Option<Fault>) -> (Replay, Rc<RefCell<Vec<Observation>>>) {
  let log = Rc::new(RefCell::new(Vec::new()));
  (Replay { fault, state: WatchState::NEW, action: Action::Nothing, verdict: None, log: Rc::clone(&log) }, log)
}

fn replay_run(run: &str, fault: Option<Fault>) -> (Result<()>, Vec<Observation>) {
  let (driver, log) = driver(fault);
  let result = run_test(
    driver,
    Config {
      test_name: run.into(),
      gen_config: TestConfig {
        spec: spec(),
        main: None,
        test: run.into(),
        max_samples: Some(1),
        seed: "0x2269".into(),
      },
    },
  );
  let log = log.borrow().clone();
  (result, log)
}

#[derive(Debug, PartialEq, Eq)]
struct Divergence {
  step: usize,
  event: String,
  /// Every field that differs, with the value of the specification and the value of the fault.
  fields: Vec<(&'static str, String, String)>,
}

fn divergence(run: &str, fault: Fault) -> Divergence {
  let (result, expected) = replay_run(run, None);
  result.unwrap_or_else(|error| panic!("{run} must match without a fault: {error:#}"));
  let (result, actual) = replay_run(run, Some(fault));
  let error = result.expect_err("the fault must stop the replay at the step compared below");
  assert_eq!(error.to_string(), "State invariant failed", "{run} must stop on a state difference: {error:#}");
  let step = actual.len() - 1;
  let (expected, actual) = (expected[step].view.fields(), &actual[step]);
  let fields = actual.view.fields().into_iter().filter(|(name, value)| expected[name] != *value);
  Divergence {
    step,
    event: actual.event.clone(),
    fields: fields.map(|(name, value)| (name, expected[name].clone(), value)).collect(),
  }
}

fn diverges(step: usize, event: &str, fields: &[(&'static str, &str, &str)]) -> Divergence {
  let fields = fields.iter().map(|&(name, expected, actual)| (name, expected.into(), actual.into())).collect();
  Divergence { step, event: event.into(), fields }
}

#[test]
fn replays_every_named_run() {
  let lengths = RUNS.map(|run| {
    let (result, log) = replay_run(run, None);
    result.unwrap_or_else(|error| panic!("{run}: {error:#}"));
    log.len()
  });
  assert_eq!(lengths, [8, 17, 6, 7, 9], "each run must replay from its first state to its last");
}

#[test]
fn replays_random_traces() {
  let (driver, log) = driver(None);
  run_test(
    driver,
    Config {
      test_name: "ci_speed".into(),
      gen_config: RunConfig {
        spec: spec(),
        main: None,
        init: None,
        step: Some("slowStep".into()),
        max_samples: Some(100),
        max_steps: Some(30),
        seed: "0x2269".into(),
      },
    },
  )
  .expect("the domain must match every random trace");
  let log = log.borrow();
  let events: BTreeSet<_> = log.iter().map(|seen| seen.event.as_str()).collect();
  let effects: BTreeSet<_> = log.iter().map(|seen| seen.view.effect.as_str()).collect();
  assert_eq!(events, BTreeSet::from(["Acked", "Closed", "Interrupted", "Looked", "Rebaselined", "Started"]));
  assert_eq!(effects, BTreeSet::from(["append", "nothing", "open", "resend"]));
  assert!(log.iter().any(|seen| seen.view.watch.notice.id > 1), "a trace must reach a second notice");
}

#[test]
fn rejects_counting_the_same_records_twice() {
  assert_eq!(
    divergence("lifecycleTest", Fault::RecountsSameRecords),
    diverges(
      2,
      "Looked",
      &[
        ("effect", "nothing", "open"),
        ("notice.id", "0", "1"),
        ("notice.metrics", "", "pr"),
        ("notice.stage", "none", "pending"),
        ("pr.streak", "once", "confirmed"),
      ]
    )
  );
}

#[test]
fn rejects_replacing_the_baseline_on_close() {
  assert_eq!(
    divergence("lifecycleTest", Fault::CloseReplacesBaseline),
    diverges(13, "Closed", &[("baseline", "0", "1")])
  );
}

#[test]
fn rejects_a_second_open_notice() {
  assert_eq!(
    divergence("lifecycleTest", Fault::OpensSecondNotice),
    diverges(9, "Looked", &[("effect", "append", "open"), ("notice.id", "1", "2"), ("notice.metrics", "mq+pr", "mq"),])
  );
}

#[test]
fn rejects_losing_the_unsent_notice_on_restart() {
  assert_eq!(
    divergence("lifecycleTest", Fault::LosesNoticeOnRestart),
    diverges(6, "Interrupted", &[("notice.metrics", "pr", ""), ("notice.stage", "pending", "none")])
  );
}

#[test]
fn rejects_ending_the_streak_on_unreadable_records() {
  assert_eq!(
    divergence("lifecycleTest", Fault::UnreadableEndsStreak),
    diverges(4, "Looked", &[("pr.streak", "once", "clear")])
  );
}

#[test]
fn rejects_keeping_the_streak_after_another_verdict() {
  assert_eq!(
    divergence("brokenStreakTest", Fault::KeepsStreakAfterOtherVerdict),
    diverges(2, "Looked", &[("pr.streak", "clear", "once")])
  );
}

#[test]
fn rejects_reporting_a_metric_twice_in_one_notice() {
  assert_eq!(
    divergence("rebaselineTest", Fault::ReportsMetricTwice),
    diverges(6, "Looked", &[("effect", "nothing", "append"), ("notice.stage", "sent", "pending")])
  );
}

#[test]
fn rejects_judging_a_short_window() {
  assert_eq!(
    divergence("judgeTest", Fault::JudgesShortWindow),
    diverges(
      2,
      "Looked",
      &[("pr.countedAt", "-1", "30"), ("pr.streak", "clear", "once"), ("verdict", "insufficient", "slower"),]
    )
  );
}

#[test]
fn rejects_acknowledging_by_the_number_alone() {
  assert_eq!(
    divergence("staleAckTest", Fault::AcksByNumberAlone),
    diverges(5, "Acked", &[("notice.stage", "pending", "sent")])
  );
}
