// SPDX-License-Identifier: Apache-2.0
use std::{
  collections::{BTreeMap, BTreeSet},
  fs,
  io::ErrorKind,
  path::{Path, PathBuf},
};

use forward_trace_domain::{
  check_links, check_status, observe_status, parse_status, upstream_ref, LinkVerdict, Presence, RefVerdict, StatusTags,
  StatusVerdict,
};
use serde::Deserialize;

const DEFAULT_ROOT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../../specs/forward");

#[derive(Deserialize)]
struct LinksFile {
  #[serde(default)]
  scenarios: Option<BTreeMap<String, ScenarioLinks>>,
}

#[derive(Deserialize)]
struct ScenarioLinks {
  #[serde(default)]
  quint_runs:            Option<Vec<String>>,
  #[serde(default)]
  quint_excluded_reason: Option<String>,
  #[serde(default)]
  upstream_sources:      Option<Vec<String>>,
}

fn status_rule(verdict: StatusVerdict) -> Option<&'static str> {
  match verdict {
    | StatusVerdict::Accepted(_) => None,
    | StatusVerdict::Missing => Some("status-missing"),
    | StatusVerdict::Several => Some("status-several"),
    | StatusVerdict::ReverseDraft => Some("status-reverse-draft"),
    | StatusVerdict::Unknown => Some("status-unknown"),
  }
}

fn link_rule(verdict: LinkVerdict) -> Option<&'static str> {
  match verdict {
    | LinkVerdict::Linked => None,
    | LinkVerdict::Unlinked => Some("link-unlinked"),
    | LinkVerdict::Orphan => Some("link-orphan"),
    | LinkVerdict::NoQuint => Some("link-no-quint"),
  }
}

fn ref_rule(verdict: RefVerdict) -> Option<&'static str> {
  match verdict {
    | RefVerdict::WellFormed => None,
    | RefVerdict::UnknownForm => Some("ref-unknown-form"),
    | RefVerdict::Unpinned => Some("ref-unpinned"),
    | RefVerdict::BadAnchor => Some("ref-bad-anchor"),
    | RefVerdict::BadSuite => Some("ref-bad-suite"),
    | RefVerdict::BadCase => Some("ref-bad-case"),
    | RefVerdict::BadResource => Some("ref-bad-resource"),
  }
}

fn doc_string_delimiter(line: &str) -> Option<&'static str> {
  if line.starts_with("\"\"\"") {
    Some("\"\"\"")
  } else if line.starts_with("```") {
    Some("```")
  } else {
    None
  }
}

fn is_step_line(line: &str) -> bool {
  ["Given", "When", "Then", "And", "But", "*"]
    .iter()
    .any(|kw| line.strip_prefix(kw).is_some_and(|rest| rest.is_empty() || rest.starts_with(char::is_whitespace)))
}

fn is_scenario_header(line: &str) -> bool {
  line.starts_with("Scenario:")
    || line.starts_with("Example:")
    || line.starts_with("Scenario Outline:")
    || line.starts_with("Scenario Template:")
}

fn parse_tag_line(line: &str) -> Option<Vec<&str>> {
  if !line.starts_with('@') {
    return None;
  }
  let mut tags = Vec::new();
  for token in line.split_whitespace() {
    if token.starts_with('#') {
      break;
    }
    if !token.starts_with('@') {
      return None;
    }
    let mut rest = token;
    while let Some(after_at) = rest.strip_prefix('@') {
      match after_at.find('@') {
        | Some(0) => return None,
        | None if after_at.is_empty() => return None,
        | Some(next) => {
          tags.push(&rest[..=next]);
          rest = &after_at[next..];
        },
        | None => {
          tags.push(rest);
          rest = "";
        },
      }
    }
  }
  (!tags.is_empty()).then_some(tags)
}

fn record_scenario(
  domain: &str,
  pending_tags: &mut Vec<&str>,
  scenarios: &mut BTreeMap<String, StatusTags>,
  violations: &mut Vec<String>,
) {
  let mut ids = Vec::new();
  let mut status_tags = StatusTags::Missing;
  for tag in pending_tags.drain(..) {
    if let Some(id) = tag.strip_prefix('@').filter(|rest| rest.starts_with("SCN-")) {
      ids.push(id.to_owned());
    } else if let Some(word) = tag.strip_prefix("@status:") {
      status_tags = observe_status(status_tags, parse_status(word.as_bytes()));
    }
  }
  if ids.is_empty() {
    violations.push(format!("forward-trace: {domain}/<unnamed>: missing-scenario-id"));
  }
  for id in ids {
    if scenarios.insert(id.clone(), status_tags).is_some() {
      violations.push(format!("forward-trace: {domain}/{id}: duplicate-scenario"));
    }
  }
}

fn parse_feature_scenarios(domain: &str, text: &str, violations: &mut Vec<String>) -> BTreeMap<String, StatusTags> {
  let mut scenarios = BTreeMap::new();
  let mut pending_tags: Vec<&str> = Vec::new();
  let mut doc_string: Option<&'static str> = None;
  let mut after_step = false;
  for raw_line in text.lines() {
    let line = raw_line.trim();
    if let Some(delim) = doc_string {
      if line == delim {
        doc_string = None;
      }
      continue;
    }
    if line.is_empty() || line.starts_with('#') {
      continue;
    }
    if after_step {
      if let Some(delim) = doc_string_delimiter(line) {
        doc_string = Some(delim);
        after_step = false;
        pending_tags.clear();
        continue;
      }
    }
    if let Some(tags) = parse_tag_line(line) {
      pending_tags.extend(tags);
      after_step = false;
      continue;
    }
    if is_scenario_header(line) {
      record_scenario(domain, &mut pending_tags, &mut scenarios, violations);
      after_step = false;
    } else {
      pending_tags.clear();
      after_step = is_step_line(line);
    }
  }
  if doc_string.is_some() {
    violations.push(format!("forward-trace: {domain}: unclosed-doc-string"));
  }
  scenarios
}

fn has_quint_coverage(entry: &ScenarioLinks) -> bool {
  let has_runs = entry.quint_runs.as_ref().is_some_and(|runs| !runs.is_empty());
  let has_reason = entry.quint_excluded_reason.as_deref().is_some_and(|reason| !reason.trim().is_empty());
  has_runs || has_reason
}

fn check_domain(domain: &str, dir: &Path, violations: &mut Vec<String>) {
  let feature_path = dir.join("scenarios.feature");
  let links_path = dir.join("links.yaml");
  let feature_raw = match fs::read_to_string(&feature_path) {
    | Ok(content) => content,
    | Err(_) => {
      violations.push(format!("forward-trace: {domain}: missing-file: scenarios.feature"));
      return;
    },
  };
  let links_raw = match fs::read_to_string(&links_path) {
    | Ok(content) => content,
    | Err(_) => {
      violations.push(format!("forward-trace: {domain}: missing-file: links.yaml"));
      return;
    },
  };
  let links_file: LinksFile = match serde_saphyr::from_str(&links_raw) {
    | Ok(parsed) => parsed,
    | Err(err) => {
      violations.push(format!("forward-trace: {domain}: invalid-links-yaml: {err}"));
      return;
    },
  };

  let feature_scenarios = parse_feature_scenarios(domain, &feature_raw, violations);
  let link_scenarios = links_file.scenarios.unwrap_or_default();
  let all_ids: BTreeSet<&String> = feature_scenarios.keys().chain(link_scenarios.keys()).collect();

  for id in all_ids {
    let in_feature = feature_scenarios.get(id);
    let in_links = link_scenarios.get(id);

    if let Some(&tags) = in_feature {
      if let Some(rule) = status_rule(check_status(tags)) {
        violations.push(format!("forward-trace: {domain}/{id}: {rule}"));
      }
    }

    let presence = match (in_feature.is_some(), in_links.is_some()) {
      | (true, true) => Presence::Both,
      | (true, false) => Presence::Feature,
      | (false, true) => Presence::Links,
      | (false, false) => unreachable!("id came from feature or links"),
    };
    let quint = in_links.is_some_and(has_quint_coverage);
    if let Some(rule) = link_rule(check_links(presence, quint)) {
      violations.push(format!("forward-trace: {domain}/{id}: {rule}"));
    }

    if let Some(entry) = in_links {
      for source in entry.upstream_sources.iter().flatten() {
        let verdict = upstream_ref(source.as_bytes());
        if let Some(rule) = ref_rule(verdict) {
          violations.push(format!("forward-trace: {domain}/{id}: {rule}"));
        }
      }
    }
  }
}

fn domain_dirs(root: &Path) -> Result<Vec<(String, PathBuf)>, String> {
  let entries = match fs::read_dir(root) {
    | Ok(entries) => entries,
    | Err(err) if err.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
    | Err(err) => return Err(format!("forward-trace: cannot read {}: {err}", root.display())),
  };
  let mut domains = Vec::new();
  for entry in entries {
    let entry = entry.map_err(|err| format!("forward-trace: cannot read entry in {}: {err}", root.display()))?;
    let file_type =
      entry.file_type().map_err(|err| format!("forward-trace: cannot inspect {}: {err}", entry.path().display()))?;
    if file_type.is_dir() {
      let name = entry.file_name().to_string_lossy().into_owned();
      if !name.starts_with('.') {
        domains.push((name, entry.path()));
      }
    }
  }
  domains.sort_by(|a, b| a.0.cmp(&b.0));
  Ok(domains)
}

/// `forward-trace [--root <dir>]`: check every forward-spec domain under `specs/forward/` (or
/// `<dir>`) against the `forward-trace-domain` rules.
pub(crate) fn execute(args: &[String]) -> Result<(), String> {
  let root = match args {
    | [] => PathBuf::from(DEFAULT_ROOT),
    | [flag, dir] if flag == "--root" => PathBuf::from(dir),
    | _ => return Err("usage: forward-trace [--root <dir>]".into()),
  };
  let domains = domain_dirs(&root)?;
  let mut violations = Vec::new();
  for (domain, dir) in &domains {
    check_domain(domain, dir, &mut violations);
  }
  violations.sort();
  violations.dedup();
  if violations.is_empty() {
    println!("forward-trace: ok ({} domains)", domains.len());
    Ok(())
  } else {
    Err(violations.join("\n"))
  }
}
