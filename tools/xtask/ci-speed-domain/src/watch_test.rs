// SPDX-License-Identifier: Apache-2.0
use super::{
  super::comparison::Verdict, step, Action, Event, Metric, Notice, NoticeId, OpenNotice, Reported, RunCount, Streak,
  WatchState,
};

fn look(total: u32, verdict: Verdict) -> Event {
  Event::Looked { metric: Metric::PullRequest, total: RunCount(total), verdict }
}

const fn sent(id: u32, metrics: Reported) -> OpenNotice {
  OpenNotice { id: NoticeId(id), metrics }
}

fn after(events: &[Event]) -> WatchState {
  events.iter().fold(WatchState::NEW, |state, &event| step(state, event).0)
}

fn confirmed() -> WatchState {
  after(&[look(30, Verdict::Slower), look(42, Verdict::Slower)])
}

#[test]
fn a_verdict_without_speed_keeps_the_streak() {
  let once = after(&[look(30, Verdict::Slower)]);
  for verdict in [Verdict::Unreadable, Verdict::Insufficient] {
    assert_eq!(step(once, look(60, verdict)), (once, Action::Nothing), "{verdict:?}");
  }
}

#[test]
fn any_other_counted_verdict_ends_the_streak() {
  let once = after(&[look(30, Verdict::Slower)]);
  for verdict in [Verdict::Inconclusive, Verdict::WithinMargin] {
    let (state, action) = step(once, look(42, verdict));
    assert_eq!((state.pr.streak, state.pr.counted_at, action), (Streak::Clear, Some(RunCount(42)), Action::Nothing));
  }
}

#[test]
fn a_smaller_total_changes_nothing() {
  let once = after(&[look(30, Verdict::Slower)]);
  assert_eq!(step(once, look(0, Verdict::Slower)).0, once);
}

#[test]
fn a_confirmed_metric_stays_confirmed_without_a_new_notice() {
  let sent = step(confirmed(), Event::Acked(sent(1, Reported::PullRequest))).0;
  for verdict in [Verdict::Slower, Verdict::WithinMargin, Verdict::Inconclusive] {
    let (state, action) = step(sent, look(54, verdict));
    assert_eq!((state.pr.streak, state.pr.counted_at), (Streak::Confirmed, Some(RunCount(54))), "{verdict:?}");
    assert_eq!((state.notice, action), (sent.notice, Action::Nothing), "{verdict:?}");
  }
}

#[test]
fn the_number_of_another_notice_changes_nothing() {
  let pending = confirmed();
  for event in [Event::Acked(sent(2, Reported::PullRequest)), Event::Closed(NoticeId(2))] {
    assert_eq!(step(pending, event), (pending, Action::Nothing));
  }
}

#[test]
fn a_delivery_from_before_a_metric_was_added_leaves_the_notice_unsent() {
  let slower = |total| Event::Looked { metric: Metric::MergeQueue, total: RunCount(total), verdict: Verdict::Slower };
  let (appended, action) = step(step(confirmed(), slower(30)).0, slower(42));
  assert_eq!(action, Action::Append);
  for metrics in [Reported::PullRequest, Reported::MergeQueue] {
    assert_eq!(step(appended, Event::Acked(sent(1, metrics))), (appended, Action::Nothing), "{metrics:?}");
  }
  assert_eq!(step(appended, slower(42)), (appended, Action::Resend));
  let delivered = step(appended, Event::Acked(sent(1, Reported::Both))).0;
  assert_eq!(delivered.notice, Notice::Sent(sent(1, Reported::Both)));
}

#[test]
fn closing_keeps_the_baseline_and_the_counted_runs() {
  let closed = step(confirmed(), Event::Closed(NoticeId(1))).0;
  assert_eq!(closed.notice, Notice::None { last: NoticeId(1) });
  assert_eq!(closed.baseline, WatchState::NEW.baseline);
  assert_eq!((closed.pr.streak, closed.pr.counted_at), (Streak::Clear, Some(RunCount(42))));
}
