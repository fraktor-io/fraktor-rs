// SPDX-License-Identifier: Apache-2.0
//! Retired-node and carried-case lineage checks mirroring `ledger/tools/lineage.py`.

use std::collections::{BTreeMap, BTreeSet};

use super::{
  approval::{is_calendar_day, is_valid_case_record, CaseRecordKind},
  yaml::YamlValue,
};

const CARRIED_TEXT_KEYS: [&str; 6] = ["name", "from", "source", "rust_test", "verified_against", "evidence"];
const CARRIED_STATUSES: [&str; 3] = ["unported", "red", "green"];

fn push_problem(problems: &mut BTreeMap<String, Vec<String>>, key: impl Into<String>, message: impl Into<String>) {
  problems.entry(key.into()).or_default().push(message.into());
}

fn collect_trimmed_names(items: &[YamlValue]) -> Vec<String> {
  items
    .iter()
    .filter(|item| item.is_map())
    .filter_map(|item| item.get("name").and_then(YamlValue::as_str))
    .filter(|name| !name.trim().is_empty())
    .map(|name| name.trim().to_owned())
    .collect()
}

struct RetiredSideIndex<'a> {
  retired_by_id:         BTreeMap<&'a str, &'a YamlValue>,
  successors_by_retired: BTreeMap<&'a str, Vec<Option<&'a str>>>,
}

fn retired_side_problems<'a>(
  by_id: &BTreeMap<&'a str, &'a YamlValue>,
  retired: &'a [YamlValue],
  problems: &mut BTreeMap<String, Vec<String>>,
) -> RetiredSideIndex<'a> {
  let mut retired_by_id: BTreeMap<&'a str, &'a YamlValue> = BTreeMap::new();
  let mut successors_by_retired: BTreeMap<&'a str, Vec<Option<&'a str>>> = BTreeMap::new();
  let mut duplicated_ids: BTreeSet<&'a str> = BTreeSet::new();

  for (index, entry) in retired.iter().enumerate() {
    if !entry.is_map() {
      push_problem(problems, format!("retired[{index}]"), "退役したノードがマッピングでない");
      continue;
    }
    let rid = entry.get("id").filter(|v| v.is_case_name()).and_then(YamlValue::as_str);
    let Some(rid) = rid else {
      push_problem(problems, format!("retired[{index}]"), "退役したノードの id が空でない文字列でない");
      let successor_id =
        entry.get("retired").and_then(|r| r.get("successor")).filter(|v| v.is_text()).and_then(YamlValue::as_str);
      if let Some(sid) = successor_id {
        if by_id.contains_key(sid) {
          push_problem(problems, sid, format!("引き継ぎ元の退役記録 retired[{index}] の id が不正"));
        }
      }
      continue;
    };

    let mut own: Vec<String> = Vec::new();
    if retired_by_id.contains_key(rid) {
      own.push("退役したノードの id が重複している".to_owned());
      duplicated_ids.insert(rid);
    } else {
      retired_by_id.insert(rid, entry);
    }
    let successor_text =
      entry.get("retired").and_then(|r| r.get("successor")).filter(|v| v.is_text()).and_then(YamlValue::as_str);
    successors_by_retired.entry(rid).or_default().push(successor_text);

    if by_id.contains_key(rid) {
      own.push("退役したノードと同じ id が現行の nodes にある".to_owned());
    }
    let Some(info) = entry.get("retired").filter(|v| v.is_map()) else {
      own.push("retired がマッピングでない".to_owned());
      problems.entry(rid.to_owned()).or_default().extend(own);
      continue;
    };
    if !info.get("at").is_some_and(is_calendar_day) {
      own.push("retired.at が実在する暦日でない".to_owned());
    }
    if !info.get("reason").is_some_and(YamlValue::is_text) {
      own.push("retired.reason が空".to_owned());
    }
    let successor = successor_text.and_then(|sid| by_id.get(sid).copied());
    match successor {
      | None => own.push("retired.successor が現行のノードの id でない".to_owned()),
      | Some(succ_node) => {
        let has_carried = succ_node
          .get("cases")
          .and_then(|c| c.get("carried"))
          .and_then(YamlValue::as_seq)
          .is_some_and(|list| list.iter().any(|c| c.get("from").and_then(YamlValue::as_str) == Some(rid)));
        if !has_carried {
          own.push("後継の cases.carried にこのノードから引き継いだケースが無い".to_owned());
        }
      },
    }
    if !own.is_empty() {
      problems.entry(rid.to_owned()).or_default().extend(own);
      if let Some(sid) = successor_text.filter(|sid| by_id.contains_key(*sid)) {
        push_problem(problems, sid, format!("引き継ぎ元の退役記録 {rid} に不足がある"));
      }
    }
  }

  for rid in duplicated_ids {
    if let Some(successors) = successors_by_retired.get(rid) {
      for sid in successors.iter().flatten() {
        if by_id.contains_key(sid) {
          push_problem(problems, *sid, format!("引き継ぎ元の退役 id {rid} が重複している"));
        }
      }
    }
  }

  RetiredSideIndex { retired_by_id, successors_by_retired }
}

fn carried_count_problems(node: &YamlValue, cases: &YamlValue, carried: &[YamlValue]) -> Vec<String> {
  let mut own = Vec::new();
  let status_val = node.get("status");
  let status_str = status_val.and_then(YamlValue::as_str);
  if !status_str.is_some_and(|s| CARRIED_STATUSES.contains(&s)) {
    let repr = status_val.map(YamlValue::repr_short).unwrap_or_else(|| "None".to_owned());
    own.push(format!("引き継ぎを持つノードの status が {repr}（unported・red・green のどれでもない）"));
  }

  let excluded_val = cases.get("excluded");
  let excluded_slice: Option<&[YamlValue]> = match excluded_val {
    | None | Some(YamlValue::Null) => Some(&[]),
    | Some(YamlValue::Seq(items)) => Some(items.as_slice()),
    | Some(_) => None,
  };
  let ex_names: Vec<String> = excluded_slice.map(collect_trimmed_names).unwrap_or_default();
  let carried_names: BTreeSet<String> = collect_trimmed_names(carried).into_iter().collect();
  let ex_set: BTreeSet<String> = ex_names.iter().cloned().collect();
  if carried_names.intersection(&ex_set).next().is_some() {
    own.push("引き継いだケースが cases.excluded にもある（同じケースを移植と除外の両方に数える）".to_owned());
  }

  let not_built_val = cases.get("not_built");
  let not_built_slice: Option<&[YamlValue]> = match not_built_val {
    | None | Some(YamlValue::Null) => Some(&[]),
    | Some(YamlValue::Seq(items)) => Some(items.as_slice()),
    | Some(_) => None,
  };
  let nb_names: Vec<String> = not_built_slice.map(collect_trimmed_names).unwrap_or_default();
  let nb_set: BTreeSet<String> = nb_names.iter().cloned().collect();
  if carried_names.intersection(&nb_set).next().is_some() {
    own.push("引き継いだケースが cases.not_built にもある（同じケースを移植と作らない区分の両方に数える）".to_owned());
  }
  if ex_set.intersection(&nb_set).next().is_some() {
    own.push("同じケースが cases.excluded と cases.not_built の両方にある".to_owned());
  }

  let total = cases.get("total").and_then(YamlValue::as_int);
  let ported = cases.get("ported").and_then(YamlValue::as_int);
  let passing = cases.get("passing").and_then(YamlValue::as_int);

  if status_str == Some("green") {
    let approved = excluded_slice.is_some_and(|items| {
      ex_names.len() == items.len()
        && ex_names.len() == ex_set.len()
        && items.iter().all(|e| is_valid_case_record(e, CaseRecordKind::Excluded))
    });
    let not_built_approved = not_built_slice.is_some_and(|items| {
      nb_names.len() == items.len()
        && nb_names.len() == nb_set.len()
        && items.iter().all(|e| is_valid_case_record(e, CaseRecordKind::NotBuilt))
    });
    if !not_built_approved {
      own.push("cases.not_built に有効で一意な承認済みの記録でないものがある".to_owned());
    }
    let overlaps = carried_names.intersection(&ex_set).next().is_some()
      || carried_names.intersection(&nb_set).next().is_some()
      || ex_set.intersection(&nb_set).next().is_some();
    let counts_ok = match (total, ported, passing, excluded_slice, not_built_slice) {
      | (Some(t), Some(p), Some(pass), Some(ex), Some(nb)) => {
        pass == p && p >= (carried.len() as i64) && (t as i128) == (p as i128) + (ex.len() as i128) + (nb.len() as i128)
      },
      | _ => false,
    };
    if !(approved && not_built_approved && !overlaps && counts_ok) {
      own.push(
        "引き継ぎを持つ green のノードが total = ported + 有効で一意な承認済みの除外 + 有効で一意な承認済みの \
         not_built、passing = ported、ported >= 引き継いだ件数を満たさない"
          .to_owned(),
      );
    }
  } else {
    let carried_len = carried.len() as i64;
    if !(ported == Some(carried_len) && passing == Some(carried_len)) {
      own.push("部分移植のノードの ported と passing が引き継いだ件数と違う".to_owned());
    }
    if !matches!((total, ported), (Some(t), Some(p)) if t > p) {
      own.push("部分移植のノードの total が ported より大きい整数でない".to_owned());
    }
  }
  own
}

/// Evaluate all retirement and carryover lineage rules across active `nodes` and top-level
/// `retired`.
pub fn lineage_problems(
  nodes: &[YamlValue],
  retired_value: Option<&YamlValue>,
  known_tags: &BTreeSet<String>,
) -> BTreeMap<String, Vec<String>> {
  let mut problems: BTreeMap<String, Vec<String>> = BTreeMap::new();
  let mut by_id: BTreeMap<&str, &YamlValue> = BTreeMap::new();
  for node in nodes {
    if let Some(id) = node.get("id").filter(|v| v.is_text()).and_then(YamlValue::as_str) {
      by_id.insert(id, node);
    }
  }
  let retired_slice: &[YamlValue] = match retired_value {
    | None | Some(YamlValue::Null) => &[],
    | Some(YamlValue::Seq(items)) => items.as_slice(),
    | Some(_) => {
      push_problem(&mut problems, "retired", "台帳の retired が配列でない");
      &[]
    },
  };

  let RetiredSideIndex { retired_by_id, successors_by_retired } =
    retired_side_problems(&by_id, retired_slice, &mut problems);
  let mut carried_from: BTreeMap<&str, usize> = BTreeMap::new();
  let mut evidence_seen: BTreeSet<(String, String, String)> = BTreeSet::new();

  for (&nid, &node) in &by_id {
    let Some(cases) = node.get("cases").filter(|v| v.is_map()) else {
      continue;
    };
    let Some(carried_val) = cases.get("carried") else {
      continue;
    };
    if carried_val.is_null() {
      continue;
    }
    let Some(carried) = carried_val.as_seq() else {
      push_problem(&mut problems, nid, "cases.carried が配列でない");
      continue;
    };
    if carried.is_empty() {
      continue;
    }
    let mut names: Vec<String> = Vec::new();
    for (index, item) in carried.iter().enumerate() {
      let has_all_keys = item.is_map() && CARRIED_TEXT_KEYS.iter().all(|k| item.get(k).is_some_and(YamlValue::is_text));
      if !has_all_keys {
        push_problem(
          &mut problems,
          nid,
          format!("cases.carried[{index}] の {} が揃っていない", CARRIED_TEXT_KEYS.join("・")),
        );
        continue;
      }
      let name = item.get("name").and_then(YamlValue::as_str).unwrap_or_default().trim().to_owned();
      let from = item.get("from").and_then(YamlValue::as_str).unwrap_or_default();
      let source = item.get("source").and_then(YamlValue::as_str).unwrap_or_default().trim().to_owned();
      let rust_test = item.get("rust_test").and_then(YamlValue::as_str).unwrap_or_default().trim().to_owned();
      let verified = item.get("verified_against").and_then(YamlValue::as_str).unwrap_or_default();
      names.push(name);

      match retired_by_id.get(from) {
        | None => push_problem(&mut problems, nid, format!("cases.carried[{index}] の from が退役したノードでない")),
        | Some(origin) => {
          let expected_succ = origin.get("retired").and_then(|r| r.get("successor")).and_then(YamlValue::as_str);
          if expected_succ != Some(nid) {
            push_problem(
              &mut problems,
              nid,
              format!("cases.carried[{index}] の from の退役記録が、このノードを後継に指定していない"),
            );
          } else {
            *carried_from.entry(from).or_insert(0) += 1;
            let key = (from.to_owned(), source, rust_test);
            if !evidence_seen.insert(key) {
              push_problem(
                &mut problems,
                nid,
                format!("cases.carried[{index}] は、同じ退役元・原典の位置・Rust テストのケースと同じ証拠を使っている"),
              );
            }
          }
        },
      }
      if !known_tags.contains(verified) {
        push_problem(
          &mut problems,
          nid,
          format!("cases.carried[{index}] の verified_against が基準ファイルの知るタグでない"),
        );
      }
    }
    let unique_names: BTreeSet<&String> = names.iter().collect();
    if unique_names.len() != names.len() {
      push_problem(&mut problems, nid, "cases.carried のケース名が重複している（前後の空白を除いて比べる）");
    }
    let counted = carried_count_problems(node, cases, carried);
    if !counted.is_empty() {
      problems.entry(nid.to_owned()).or_default().extend(counted);
    }
  }

  for (rid, count) in carried_from {
    if let Some(origin) = retired_by_id.get(rid) {
      let ported = origin.get("cases").and_then(|c| c.get("ported")).and_then(YamlValue::as_int);
      if !ported.is_some_and(|p| (count as i64) <= p) {
        let ported_repr = origin
          .get("cases")
          .and_then(|c| c.get("ported"))
          .map(YamlValue::repr_short)
          .unwrap_or_else(|| "None".to_owned());
        if let Some(successors) = successors_by_retired.get(rid) {
          for sid in successors.iter().flatten() {
            if by_id.contains_key(sid) {
              push_problem(
                &mut problems,
                *sid,
                format!("退役元 {rid} から引き継いだケース {count} 件が、退役元の移植数（{ported_repr}）を超える"),
              );
            }
          }
        }
      }
    }
  }

  problems
}
