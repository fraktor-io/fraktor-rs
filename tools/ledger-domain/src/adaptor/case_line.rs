//! One node per line, as `key=value` tokens separated by spaces. The format is
//! shared with `tools/ledger-domain/differential.py`, which builds the same
//! node as a Python dict and runs the ledger tools on it.
//!
//! ```text
//! status=green triage=nb,text cases=map total=i:3 ported=i:2 passing=i:2
//!   excluded=list:a/t/-/ok/ok not_built=absent carried=0 computed=2 unstarted=0 ignored=0
//! ```
//!
//! A record is `notdict` or `NAME/REASON/ALTERNATIVE/APPROVED_BY/APPROVED_AT`,
//! records are joined with `;`.

use crate::domain::{CaseFacts, Count, NodeFacts, RecordList, RecordTally, Status, TriageFacts};

/// A parsed line: the node and the two inputs `_check_counts` takes besides it.
pub struct CaseLine {
  pub node:      NodeFacts,
  pub computed:  Option<i64>,
  pub unstarted: bool,
}

struct Record {
  dict:          bool,
  /// The stripped name when the name is a non-blank string.
  stripped_name: Option<&'static str>,
  /// The name has no surrounding white space (`excluded_approvals.is_case_name`).
  exact_name:    bool,
  reason:        bool,
  alternative:   bool,
  approved:      bool,
}

#[derive(Clone, Copy)]
enum Kind {
  Excluded,
  NotBuilt,
}

pub fn parse(line: &str) -> Result<CaseLine, String> {
  let mut status = Status::Other;
  let mut triage = None;
  let mut cases_kind = "absent";
  let (mut total, mut ported, mut passing) = (Count::Missing, Count::Missing, Count::Missing);
  let (mut excluded, mut not_built) = ("absent", "absent");
  let (mut carried, mut computed, mut unstarted, mut ignored) = (0u32, None, false, 0u32);
  for token in line.split_whitespace() {
    let (key, value) = token.split_once('=').ok_or_else(|| format!("no `=` in {token}"))?;
    match key {
      | "status" => status = parse_status(value),
      | "triage" => triage = parse_triage(value)?,
      | "cases" => cases_kind = value,
      | "total" => total = parse_count(value)?,
      | "ported" => ported = parse_count(value)?,
      | "passing" => passing = parse_count(value)?,
      | "excluded" => excluded = value,
      | "not_built" => not_built = value,
      | "carried" => carried = value.parse().map_err(|e| format!("carried: {e}"))?,
      | "computed" => computed = if value == "none" { None } else { Some(parse_int(value)?) },
      | "unstarted" => unstarted = value == "1",
      | "ignored" => ignored = value.parse().map_err(|e| format!("ignored: {e}"))?,
      | _ => return Err(format!("unknown key {key}")),
    }
  }
  let cases = match cases_kind {
    | "map" => {
      let excluded_records = parse_records(excluded)?;
      let not_built_records = parse_records(not_built)?;
      Some(CaseFacts {
        total,
        ported,
        passing,
        excluded: tally(excluded, excluded_records.as_deref(), Kind::Excluded),
        not_built: tally(not_built, not_built_records.as_deref(), Kind::NotBuilt),
        cross_duplicate: shares_a_name(excluded_records.as_deref(), not_built_records.as_deref()),
      })
    },
    | "absent" | "notmap" => None,
    | other => return Err(format!("cases={other}")),
  };
  Ok(CaseLine {
    node: NodeFacts {
      status,
      triage,
      cases,
      cases_malformed: cases_kind == "notmap",
      carried_cases: carried,
      ignored_counted: ignored,
    },
    computed,
    unstarted,
  })
}

fn parse_status(value: &str) -> Status {
  match value {
    | "green" => Status::Green,
    | "not_built" => Status::NotBuilt,
    | "do_not_port" => Status::DoNotPort,
    | _ => Status::Other,
  }
}

fn parse_triage(value: &str) -> Result<Option<TriageFacts>, String> {
  match value {
    | "absent" | "notmap" => Ok(None),
    | _ => {
      let (kind, reason) = value.split_once(',').ok_or_else(|| format!("triage={value}"))?;
      Ok(Some(TriageFacts { kind_is_not_built: kind == "nb", reason_is_text: reason == "text" }))
    },
  }
}

fn parse_int(value: &str) -> Result<i64, String> {
  value.parse().map_err(|e| format!("{value}: {e}"))
}

fn parse_count(value: &str) -> Result<Count, String> {
  match value {
    | "absent" | "null" => Ok(Count::Missing),
    | "true" | "str" => Ok(Count::NotInteger),
    | _ => match value.strip_prefix("i:") {
      | Some(v) => Ok(Count::Value(parse_int(v)?)),
      | None => Err(format!("count {value}")),
    },
  }
}

fn parse_records(value: &str) -> Result<Option<Vec<Record>>, String> {
  let Some(body) = value.strip_prefix("list:") else {
    return Ok(None);
  };
  body.split(';').filter(|r| !r.is_empty()).map(parse_record).collect::<Result<Vec<_>, _>>().map(Some)
}

fn parse_record(value: &str) -> Result<Record, String> {
  if value == "notdict" {
    return Ok(Record {
      dict:          false,
      stripped_name: None,
      exact_name:    false,
      reason:        false,
      alternative:   false,
      approved:      false,
    });
  }
  let fields: Vec<&str> = value.split('/').collect();
  let [name, reason, alternative, by, at] = fields[..] else {
    return Err(format!("record {value}"));
  };
  let (stripped_name, exact_name) = match name {
    | "a" => (Some("a"), true),
    | "b" => (Some("b"), true),
    | "c" => (Some("c"), true),
    | "pa" => (Some("a"), false),
    | "-" | "blank" => (None, false),
    | other => return Err(format!("name {other}")),
  };
  Ok(Record {
    dict: true,
    stripped_name,
    exact_name,
    reason: reason == "t",
    alternative: alternative == "t",
    approved: by == "ok" && at == "ok",
  })
}

fn tally(value: &str, records: Option<&[Record]>, kind: Kind) -> RecordList {
  match (value, records) {
    | (_, Some(records)) => RecordList::List(RecordTally {
      len:             records.len() as u32,
      invalid:         records.iter().filter(|r| !is_valid(r, kind)).count() as u32,
      duplicate_names: has_duplicate(records),
    }),
    | ("absent" | "null", None) => RecordList::Missing,
    | ("str", None) => RecordList::NotList { truthy: true },
    | (_, None) => RecordList::NotList { truthy: false },
  }
}

/// `excluded_approvals.is_valid_case_record`.
fn is_valid(r: &Record, kind: Kind) -> bool {
  let text = r.dict && r.stripped_name.is_some() && r.exact_name && r.reason && r.approved;
  match kind {
    | Kind::NotBuilt => text && r.alternative,
    | Kind::Excluded => text,
  }
}

fn names(records: &[Record]) -> Vec<&'static str> {
  records.iter().filter(|r| r.dict).filter_map(|r| r.stripped_name).collect()
}

fn has_duplicate(records: &[Record]) -> bool {
  let names = names(records);
  names.iter().enumerate().any(|(i, n)| names[..i].contains(n))
}

fn shares_a_name(excluded: Option<&[Record]>, not_built: Option<&[Record]>) -> bool {
  match (excluded, not_built) {
    | (Some(e), Some(n)) => {
      let e = names(e);
      names(n).iter().any(|name| e.contains(name))
    },
    | _ => false,
  }
}
