// SPDX-License-Identifier: Apache-2.0
//! Mechanical metrics of an arm over its runs, and the decision rules of #1118.
use std::{
  collections::{BTreeMap, BTreeSet},
  fs,
  path::Path,
};

use pr_agent_eval_domain::{adopt, bar, halves, non_finding, overlaps, spread, NonFinding, Runs, Tally, Verdict};
use serde_json::{json, Value};

use crate::{
  data::{self, range, Class, Entry, Label, Manifest, Row},
  Result,
};

/// One arm scored against the labels: per-run counts and the recurrence of every label.
pub struct Arm {
  pub runs:       Vec<RunCounts>,
  pub recurrence: BTreeMap<String, u32>,
  pub recall:     BTreeMap<String, u32>,
  pub unlabelled: Vec<Row>,
  pub slots:      u32,
}

#[derive(Default)]
pub struct RunCounts {
  findings:       u32,
  valid:          u32,
  false_findings: u32,
  non_valid:      u32,
  unlabelled:     u32,
  pattern_hits:   u32,
  control:        u32,
}

/// A row takes the class of a label with the same text on overlapping lines of the same path,
/// otherwise the class all overlapping labels agree on. Anything else needs a hand label.
fn classify(row: &Row, entry: &Entry, labels: &[Label]) -> Option<Class> {
  let near: Vec<&Label> = labels
    .iter()
    .filter(|l| l.pr == entry.pr && entry.labelled_at(&l.commit) && l.path == row.path)
    .filter(|l| overlaps(range(l.lines), range(row.lines)))
    .collect();
  if let Some(same) = near.iter().find(|l| l.text == row.text) {
    return Some(same.class);
  }
  let first = near.first()?.class;
  near.iter().all(|l| l.class == first).then_some(first)
}

fn read_run(dir: &Path, manifest: &Manifest) -> Result<Vec<(String, Row)>> {
  let mut rows = Vec::new();
  for (id, entry) in manifest.entries() {
    for command in &manifest.commands {
      let path = dir.join(format!("{id}.{command}.json"));
      let output: Value = data::read_json(&path).map_err(|e| format!("incomplete run: {e}"))?;
      rows.extend(data::parse(&id, entry.pr, command, &output).into_iter().map(|r| (id.clone(), r)));
    }
  }
  Ok(rows)
}

pub fn score(data_dir: &Path, arm_dir: &Path) -> Result<Arm> {
  let manifest = data::manifest(data_dir)?;
  let labels = data::labels(data_dir)?;
  let entries: BTreeMap<String, &Entry> = manifest.entries().collect();
  let frozen: Vec<&Label> =
    labels.iter().filter(|l| entries.values().any(|e| e.pr == l.pr && e.labelled_at(&l.commit))).collect();
  let recurrence = frozen.iter().map(|l| (l.id.clone(), 0)).collect();
  let slots = manifest.runs * u32::try_from(entries.len())?;
  let mut arm = Arm { runs: Vec::new(), recurrence, recall: BTreeMap::new(), unlabelled: Vec::new(), slots };
  for run in 1..=manifest.runs {
    let rows = read_run(&arm_dir.join(format!("run-{run}")), &manifest)?;
    let mut counts = RunCounts::default();
    for label in &frozen {
      let seen = rows.iter().any(|(id, r)| {
        entries[id].pr == label.pr
          && entries[id].labelled_at(&label.commit)
          && r.path == label.path
          && overlaps(range(r.lines), range(label.lines))
      });
      *arm.recurrence.entry(label.id.clone()).or_default() += u32::from(seen);
    }
    for (id, entry) in &entries {
      for target in &entry.recall {
        let seen = rows
          .iter()
          .any(|(r, row)| r == id && row.path == target.path && overlaps(range(row.lines), range(target.lines)));
        *arm.recall.entry(format!("{id} {}", target.defect)).or_default() += u32::from(seen);
      }
    }
    for (id, row) in rows {
      let entry = entries[&id];
      counts.findings += 1;
      counts.control += u32::from(entry.control);
      counts.pattern_hits += u32::from(non_finding(&row.header, &row.text));
      match classify(&row, entry, &labels) {
        | Some(class) => {
          counts.valid += u32::from(class.valid());
          counts.false_findings += u32::from(class.false_finding());
          counts.non_valid += u32::from(!class.valid());
        },
        | None => {
          counts.unlabelled += 1;
          counts.non_valid += 1;
          if !arm.unlabelled.iter().any(|u| u.entry == row.entry && u.path == row.path && u.text == row.text) {
            arm.unlabelled.push(row);
          }
        },
      }
    }
    arm.runs.push(counts);
  }
  Ok(arm)
}

impl Arm {
  pub fn tally(&self) -> Tally {
    let sum = |f: fn(&RunCounts) -> u32| self.runs.iter().map(f).sum::<u32>();
    Tally {
      valid:          sum(|r| r.valid),
      false_findings: sum(|r| r.false_findings),
      non_valid:      sum(|r| r.non_valid),
      slots:          self.slots,
      pattern_hits:   sum(|r| r.pattern_hits),
      unlabelled:     sum(|r| r.unlabelled),
    }
  }

  fn non_valid_runs(&self) -> Result<Runs> {
    match self.runs.as_slice() {
      | [a, b, c] => Ok(Runs { first: a.non_valid, second: b.non_valid, third: c.non_valid }),
      | _ => Err("adoption needs exactly three runs".into()),
    }
  }
}

pub fn wilson(k: u32, n: u32) -> Value {
  if n == 0 {
    return Value::Null;
  }
  let (k, n, z) = (f64::from(k), f64::from(n), 1.96_f64);
  let p = k / n;
  let centre = (p + z * z / (2.0 * n)) / (1.0 + z * z / n);
  let half = z * (p * (1.0 - p) / n + z * z / (4.0 * n * n)).sqrt() / (1.0 + z * z / n);
  let round = |x: f64| (x * 10000.0).round() / 10000.0;
  json!([round((centre - half).max(0.0)), round((centre + half).min(1.0))])
}

fn ratio(k: u32, n: u32) -> Value {
  json!({"count": k, "of": n, "rate": if n == 0 { Value::Null } else { json!(f64::from(k) / f64::from(n)) }, "ci95": wilson(k, n)})
}

fn verdict_code(verdict: Verdict) -> String {
  match verdict {
    | Verdict::Blocking => "blocking".to_owned(),
    | Verdict::Rejected(reason) => format!("rejected:{reason:?}"),
  }
}

/// The arm's report. With a baseline it also carries the adoption and halving decisions.
pub fn report(data_dir: &Path, name: &str, arm: &Arm, baseline: Option<&Arm>) -> Result<Value> {
  let labels = data::labels(data_dir)?;
  let valid_ids: Vec<&String> = labels.iter().filter(|l| l.class.valid()).map(|l| &l.id).collect();
  let t = arm.tally();
  let per_pr = arm.slots / u32::try_from(arm.runs.len().max(1))?;
  let runs: Vec<Value> = arm
    .runs
    .iter()
    .map(|r| {
      json!({"findings": r.findings, "findings_per_pr": f64::from(r.findings) / f64::from(per_pr),
      "non_valid": r.non_valid, "non_valid_per_pr": f64::from(r.non_valid) / f64::from(per_pr),
      "pattern_hits": r.pattern_hits, "control_findings": r.control, "valid": r.valid,
      "false": r.false_findings, "unlabelled": r.unlabelled})
    })
    .collect();
  let field_spread = |f: fn(&RunCounts) -> u32| {
    let values: Vec<u32> = arm.runs.iter().map(f).collect();
    values.iter().max().unwrap_or(&0) - values.iter().min().unwrap_or(&0)
  };
  let findings = arm.runs.iter().map(|r| r.findings).sum::<u32>();
  let mut out = json!({
    "arm": name, "runs": runs, "pull_requests": per_pr,
    "spread": {"findings": field_spread(|r| r.findings), "non_valid": field_spread(|r| r.non_valid),
      "pattern_hits": field_spread(|r| r.pattern_hits), "control_findings": field_spread(|r| r.control)},
    "precision": ratio(t.valid, t.valid + t.false_findings),
    "false_rate": ratio(t.false_findings, findings),
    "non_valid_share": ratio(t.non_valid, findings),
    "non_valid_per_pr": f64::from(t.non_valid) / f64::from(t.slots.max(1)),
    "pattern_share": ratio(t.pattern_hits, findings),
    "unlabelled": t.unlabelled,
    "recurrence": arm.recurrence,
    "recall": arm.recall,
    "valid_recurrence": valid_ids.iter().filter_map(|id| arm.recurrence.get(*id).map(|n| (id.as_str(), *n)))
      .collect::<BTreeMap<_, _>>(),
    "bar": verdict_code(bar(t)),
  });
  if let Some(a0) = baseline {
    let kept = valid_ids.iter().all(|id| arm.recurrence.get(*id).unwrap_or(&0) >= a0.recurrence.get(*id).unwrap_or(&0));
    let (a0_runs, arm_runs) = (a0.non_valid_runs()?, arm.non_valid_runs()?);
    out["a0_spread_non_valid"] = json!(spread(a0_runs));
    out["recurrence_kept"] = json!(kept);
    out["adopted"] = json!(adopt(a0_runs, arm_runs, kept));
    out["halves"] = json!(halves(a0_runs, arm_runs));
  }
  Ok(out)
}

/// Reproduces the census numbers of #1117 from the label file.
pub fn census(data_dir: &Path) -> Result<Value> {
  let labels = data::labels(data_dir)?;
  let manifest = data::manifest(data_dir)?;
  let n = u32::try_from(labels.len())?;
  let count = |f: &dyn Fn(&Label) -> bool| u32::try_from(labels.iter().filter(|l| f(l)).count()).unwrap_or(u32::MAX);
  let valid = count(&|l| l.class.valid());
  let false_findings = count(&|l| l.class.false_finding());
  let unique = count(&|l| l.class == Class::TpUnique);
  let hits: BTreeMap<&str, u32> =
    NonFinding::ALL.iter().map(|p| (p.code(), count(&|l| p.matches(&l.header, &l.text)))).collect();
  let dropped = count(&|l| non_finding(&l.header, &l.text));
  let valid_dropped = count(&|l| l.class.valid() && non_finding(&l.header, &l.text));
  let in_tier = |tier: &[Entry]| count(&|l| tier.iter().any(|e| e.pr == l.pr && e.labelled_at(&l.commit)));
  let tally = Tally {
    valid,
    false_findings,
    non_valid: n - valid,
    slots: u32::try_from(labels.iter().map(|l| l.pr).collect::<BTreeSet<_>>().len())?,
    pattern_hits: dropped,
    unlabelled: 0,
  };
  Ok(json!({
    "findings": n, "valid": valid, "false": false_findings, "unique": unique,
    "precision_all": ratio(valid, n), "precision_decided": ratio(valid, valid + false_findings),
    "unique_rate": ratio(unique, n), "false_rate": ratio(false_findings, n),
    "patterns": hits, "pattern_matches": dropped, "valid_matching_patterns": valid_dropped,
    "tier1_labels": in_tier(&manifest.tier1), "tier2_labels": in_tier(&manifest.tier2),
    "bar": verdict_code(bar(tally)),
  }))
}

pub fn write(path: &Path, value: &Value) -> Result<()> {
  fs::write(path, serde_json::to_string_pretty(value)? + "\n")?;
  Ok(())
}
