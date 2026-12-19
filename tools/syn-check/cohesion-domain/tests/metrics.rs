// SPDX-License-Identifier: Apache-2.0
use cohesion_domain::{DirFacts, FLAT_LIMIT, Metric, PREFIX_LIMIT, Verdict, contributions, head_joins, is_leaf, judge};

#[test]
fn each_leaf_contributes_to_every_token_boundary() {
  assert!(contributions("dead_letter_log", true).eq([
    Metric::Flat,
    Metric::Prefix("dead"),
    Metric::Prefix("dead_letter")
  ]));
  assert!(contributions("fsm", true).eq([Metric::Flat]));
  // A stem made of punctuation is still a prefix, never the directory itself.
  assert!(contributions("-_a", true).eq([Metric::Flat, Metric::Prefix("-")]));
  assert!(contributions("fsm_test", false).next().is_none());
}

#[test]
fn only_plain_files_are_leaves() {
  assert!(is_leaf(false, false, false, false, false));
  for excluded in 0..5 {
    let flags = [0, 1, 2, 3, 4].map(|bit| bit == excluded);
    assert!(!is_leaf(flags[0], flags[1], flags[2], flags[3], flags[4]));
  }
}

#[test]
fn a_head_joins_only_a_group_with_a_member() {
  assert!(head_joins(true, 1));
  assert!(!head_joins(true, 0));
  assert!(!head_joins(false, 5));
}

fn every_fact(limit: u32) -> Vec<DirFacts> {
  let caps: Vec<_> = [None].into_iter().chain((0..=limit + 2).map(Some)).collect();
  let mut all = Vec::new();
  for count in 0..=limit + 2 {
    for &base_cap in &caps {
      for &cand_cap in &caps {
        for added_leaf in [false, true] {
          all.push(DirFacts { count, limit, base_cap, cand_cap, added_leaf });
        }
      }
    }
  }
  all
}

#[test]
fn clean_means_within_limit_or_an_exact_closed_row_no_larger_than_the_base() {
  for limit in [FLAT_LIMIT, PREFIX_LIMIT] {
    for facts in every_fact(limit) {
      let exact = facts.cand_cap == Some(facts.count)
        && facts.count > limit
        && facts.base_cap.is_some_and(|base| facts.count <= base)
        && !facts.added_leaf;
      let unlocked = facts.cand_cap.is_none() && facts.count <= limit;
      assert_eq!(judge(facts) == Verdict::Clean, exact || unlocked, "{facts:?}");
    }
  }
}

#[test]
fn rows_new_or_raised_against_the_base_dominate() {
  for facts in every_fact(PREFIX_LIMIT) {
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
fn a_locked_directory_rejects_an_added_leaf_at_its_cap() {
  let facts = DirFacts { count: 6, limit: PREFIX_LIMIT, base_cap: Some(6), cand_cap: Some(6), added_leaf: true };
  assert_eq!(judge(facts), Verdict::ClosedDirAddition);
  assert_eq!(judge(DirFacts { added_leaf: false, ..facts }), Verdict::Clean);
  assert_eq!(judge(DirFacts { count: 7, ..facts }), Verdict::ClosedDirAddition);
  assert_eq!(judge(DirFacts { count: 5, ..facts }), Verdict::Stale);
  assert_eq!(judge(DirFacts { count: 7, added_leaf: false, ..facts }), Verdict::Growth);
  assert_eq!(
    judge(DirFacts { count: 7, cand_cap: Some(8), base_cap: Some(8), added_leaf: false, ..facts }),
    Verdict::Tighten
  );
}
