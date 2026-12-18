// SPDX-License-Identifier: Apache-2.0
use complexity_domain::{COGNITIVE_LIMIT, CYCLOMATIC_LIMIT, FuncFacts, Metric, Verdict, judge, limit};

fn every_fact(limit: u32) -> Vec<FuncFacts> {
  let caps: Vec<_> = [None].into_iter().chain((0..=limit + 2).map(Some)).collect();
  let mut all = Vec::new();
  for score in 0..=limit + 2 {
    for &base_cap in &caps {
      for &cand_cap in &caps {
        for shared in [false, true] {
          all.push(FuncFacts { score, limit, base_cap, cand_cap, shared });
        }
      }
    }
  }
  all
}

#[test]
fn each_metric_has_its_own_limit_of_fifteen() {
  assert_eq!((limit(Metric::Cyclomatic), limit(Metric::Cognitive)), (CYCLOMATIC_LIMIT, COGNITIVE_LIMIT));
  assert_eq!((CYCLOMATIC_LIMIT, COGNITIVE_LIMIT), (15, 15));
}

#[test]
fn clean_means_within_limit_or_an_exact_row_no_larger_than_the_base() {
  for facts in every_fact(CYCLOMATIC_LIMIT) {
    let exact = facts.cand_cap == Some(facts.score)
      && facts.score > facts.limit
      && facts.base_cap.is_some_and(|base| facts.score <= base)
      && !facts.shared;
    let unlocked = facts.cand_cap.is_none() && facts.score <= facts.limit;
    assert_eq!(judge(facts) == Verdict::Clean, exact || unlocked, "{facts:?}");
  }
}

#[test]
fn rows_new_or_raised_against_the_base_dominate() {
  for facts in every_fact(COGNITIVE_LIMIT) {
    let expected = match (facts.base_cap, facts.cand_cap) {
      | (None, Some(_)) => Some(Verdict::NewRow),
      | (Some(base), Some(cap)) if cap > base => Some(Verdict::RaisedRow),
      | _ => None,
    };
    if let Some(verdict) = expected {
      assert_eq!(judge(facts), verdict, "{facts:?}");
    }
  }
}

#[test]
fn a_locked_score_must_match_its_row() {
  let facts = FuncFacts { score: 17, limit: COGNITIVE_LIMIT, base_cap: Some(17), cand_cap: Some(17), shared: false };
  assert_eq!(judge(facts), Verdict::Clean);
  assert_eq!(judge(FuncFacts { score: 18, ..facts }), Verdict::Growth);
  assert_eq!(judge(FuncFacts { score: 16, ..facts }), Verdict::Tighten);
  assert_eq!(judge(FuncFacts { score: 15, ..facts }), Verdict::Stale);
  assert_eq!(judge(FuncFacts { score: 0, ..facts }), Verdict::Stale);
  assert_eq!(judge(FuncFacts { cand_cap: None, ..facts }), Verdict::Overflow);
}

#[test]
fn a_locked_name_over_its_limit_has_one_definition() {
  let facts = FuncFacts { score: 17, limit: CYCLOMATIC_LIMIT, base_cap: Some(17), cand_cap: Some(17), shared: true };
  assert_eq!(judge(facts), Verdict::SharedRow);
  assert_eq!(judge(FuncFacts { score: 16, ..facts }), Verdict::SharedRow);
  assert_eq!(judge(FuncFacts { score: 15, ..facts }), Verdict::Stale);
  assert_eq!(judge(FuncFacts { cand_cap: None, ..facts }), Verdict::Overflow);
  assert_eq!(judge(FuncFacts { cand_cap: None, score: 15, ..facts }), Verdict::Clean);
}

#[test]
fn measurement_versions_compare_against_the_checkers_own_lock() {
  use complexity_domain::{Measurement, measurement};
  assert_eq!(measurement(1, 1), Measurement::Same);
  assert_eq!(measurement(1, 2), Measurement::Raised);
  assert_eq!(measurement(2, 1), Measurement::Lowered);
}

#[test]
fn a_newer_measurement_is_bounded_by_the_base_rows() {
  use complexity_domain::judge_raised;
  for facts in every_fact(CYCLOMATIC_LIMIT) {
    let verdict = judge_raised(facts);
    let bounded = facts.score <= facts.limit || facts.base_cap.is_some_and(|base| facts.score <= base && !facts.shared);
    assert_eq!(verdict == Verdict::Clean, bounded, "{facts:?}");
    assert!(!matches!(verdict, Verdict::NewRow | Verdict::RaisedRow | Verdict::Tighten | Verdict::Stale), "{facts:?}");
  }
}
