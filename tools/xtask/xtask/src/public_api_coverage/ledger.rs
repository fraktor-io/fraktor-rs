// SPDX-License-Identifier: Apache-2.0
//! Ledger TSV, evidence profile JSON, baseline snapshot, and entry classification.
use std::{
  collections::{BTreeMap, BTreeSet},
  fmt, fs,
  path::Path,
};

use public_api_coverage_domain::{
  baseline_snapshot_valid, classify_entry, validate_evidence_profile, validate_exclusion_for_api,
  validate_exclusion_profile, EntryFact, EntryVerdict, ExclusionContext, ExclusionError, ExclusionKind,
};
use serde::de::{self, DeserializeSeed, Deserializer, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

use super::inventory::Inventory;

pub(super) const LEDGER: &str = "docs/verification/public-api-coverage.tsv";
pub(super) const PROFILES: &str = "docs/verification/public-api-evidence.json";
pub(super) const BASELINE: &str = "docs/verification/public-api-baseline.sha256";
pub(super) const BASELINE_SNAPSHOT_HASH: &str = "60576e7cf5c95bcb0b996975647febf7c7fbeff3ea6c44de2ae5a5159fade1d8";
pub(super) const AXES: [&str; 4] = ["quint", "mbt", "pbt", "lean"];
const TESTKITS: [&str; 3] = ["fraktor_testkit::", "fraktor_testkit_typed::", "fraktor_stream_testkit::"];
const EMPTY_REASONS: [&str; 10] = ["", "-", "なし", "None", "none", "N/A", "n/a", "TBD", "TODO", ""];

#[derive(Debug)]
pub(super) struct Profile {
  pub(super) axes: Vec<(String, Vec<String>)>,
  pub(super) exclusion: Option<(ExclusionKind, String)>,
  pub(super) priority: Option<u8>,
}

pub(super) fn is_profile_id(text: &str) -> bool {
  let bytes = text.as_bytes();
  !bytes.is_empty()
    && bytes[0].is_ascii_lowercase()
    && bytes.iter().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
}

fn meaningful(value: Option<&Value>) -> bool {
  value.and_then(Value::as_str).is_some_and(|s| {
    let trimmed = s.trim();
    !trimmed.is_empty() && !EMPTY_REASONS.contains(&trimmed)
  })
}

fn parse_exclusion_kind(raw: &str) -> Option<ExclusionKind> {
  match raw {
    | "baseline-gap" => Some(ExclusionKind::BaselineGap),
    | "pure-dto-accessor" => Some(ExclusionKind::PureDtoAccessor),
    | "reexport-facade" => Some(ExclusionKind::ReexportFacade),
    | "test-harness" => Some(ExclusionKind::TestHarness),
    | _ => {
      let digits = raw.strip_prefix("pending-issue:#")?;
      let first = digits.as_bytes().first()?;
      if matches!(first, b'1'..=b'9') && digits.bytes().all(|b| b.is_ascii_digit()) {
        Some(ExclusionKind::PendingIssue)
      } else {
        None
      }
    },
  }
}

pub(super) fn parse_unique_json(text: &str) -> Result<Value, String> {
  struct UniqueValue;
  impl<'de> DeserializeSeed<'de> for UniqueValue {
    type Value = Value;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Value, D::Error> {
      struct V;
      impl<'de> Visitor<'de> for V {
        type Value = Value;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
          f.write_str("any valid JSON value")
        }

        fn visit_bool<E>(self, v: bool) -> Result<Value, E> {
          Ok(Value::Bool(v))
        }

        fn visit_i64<E>(self, v: i64) -> Result<Value, E> {
          Ok(Value::Number(v.into()))
        }

        fn visit_u64<E>(self, v: u64) -> Result<Value, E> {
          Ok(Value::Number(v.into()))
        }

        fn visit_f64<E: de::Error>(self, v: f64) -> Result<Value, E> {
          serde_json::Number::from_f64(v).map(Value::Number).ok_or_else(|| E::custom("non-finite float"))
        }

        fn visit_str<E>(self, v: &str) -> Result<Value, E> {
          Ok(Value::String(v.to_owned()))
        }

        fn visit_string<E>(self, v: String) -> Result<Value, E> {
          Ok(Value::String(v))
        }

        fn visit_none<E>(self) -> Result<Value, E> {
          Ok(Value::Null)
        }

        fn visit_unit<E>(self) -> Result<Value, E> {
          Ok(Value::Null)
        }

        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Value, A::Error> {
          let mut out = Vec::new();
          while let Some(elem) = seq.next_element_seed(UniqueValue)? {
            out.push(elem);
          }
          Ok(Value::Array(out))
        }

        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Value, A::Error> {
          let mut out = Map::new();
          while let Some(key) = map.next_key::<String>()? {
            if out.contains_key(&key) {
              return Err(de::Error::custom(format!("duplicate JSON key `{key}`")));
            }
            let val = map.next_value_seed(UniqueValue)?;
            out.insert(key, val);
          }
          Ok(Value::Object(out))
        }
      }
      deserializer.deserialize_any(V)
    }
  }
  let mut de = serde_json::Deserializer::from_str(text);
  let value = UniqueValue.deserialize(&mut de).map_err(|e| e.to_string())?;
  de.end().map_err(|e| e.to_string())?;
  Ok(value)
}

pub(super) fn load_ledger(root: &Path) -> Result<BTreeMap<String, (usize, String)>, String> {
  let path = root.join(LEDGER);
  let text = fs::read_to_string(&path).map_err(|e| format!("{}: {e}", path.display()))?;
  let mut lines = text.lines();
  if lines.next() != Some("api\tprofile") {
    return Err(format!("{LEDGER}: expected header 'api<TAB>profile'"));
  }
  let mut entries = BTreeMap::new();
  let mut prev_api: Option<String> = None;
  for (idx, line) in lines.enumerate() {
    let number = idx + 2;
    let Some((api, profile)) = line.split_once('\t') else {
      return Err(format!("{LEDGER}:{number}: expected API line and profile ID separated by a tab"));
    };
    if !api.starts_with("pub ") || !is_profile_id(profile) {
      return Err(format!("{LEDGER}:{number}: expected API line and profile ID separated by a tab"));
    }
    if let Some(prev) = &prev_api {
      if api <= prev.as_str() {
        return Err(format!("{LEDGER}:{number}: duplicate or out-of-order API line `{api}`"));
      }
    }
    prev_api = Some(api.to_owned());
    entries.insert(api.to_owned(), (number, profile.to_owned()));
  }
  Ok(entries)
}

fn parse_exclusion(map: &Map<String, Value>) -> Result<Profile, String> {
  let Some(raw) = map.get("exclude").and_then(Value::as_str) else {
    return Err(format!("unknown exclusion `{}`", map.get("exclude").unwrap_or(&Value::Null)));
  };
  let Some(kind) = parse_exclusion_kind(raw) else {
    return Err(format!("unknown exclusion `{raw}`"));
  };
  let reason_ok = meaningful(map.get("reason"));
  if !reason_ok {
    return Err("exclusion requires a non-empty reason".into());
  }
  if kind == ExclusionKind::BaselineGap {
    let keys_ok =
      map.len() == 3 && map.contains_key("exclude") && map.contains_key("reason") && map.contains_key("priority");
    let priority = map.get("priority").and_then(Value::as_u64).and_then(|p| u8::try_from(p).ok()).unwrap_or(0);
    if !validate_exclusion_profile(kind, reason_ok, keys_ok, priority) {
      return Err("baseline-gap requires priority 1, 2, or 3".into());
    }
    return Ok(Profile { axes: Vec::new(), exclusion: Some((kind, raw.to_owned())), priority: Some(priority) });
  }
  let keys_ok = map.len() == 2 && map.contains_key("exclude") && map.contains_key("reason");
  if !validate_exclusion_profile(kind, reason_ok, keys_ok, 0) {
    return Err("an exclusion must contain only exclude and reason".into());
  }
  Ok(Profile { axes: Vec::new(), exclusion: Some((kind, raw.to_owned())), priority: None })
}

fn parse_profile(value: &Value) -> Result<Profile, String> {
  let Some(map) = value.as_object() else {
    return Err("expected a profile object".into());
  };
  if map.contains_key("exclude") {
    return parse_exclusion(map);
  }
  let mut axes = Vec::new();
  let mut present_axes = BTreeSet::new();
  for axis in AXES {
    if map.contains_key(axis) {
      present_axes.insert(axis);
    }
  }
  let keys_ok = map.len() == present_axes.len() + usize::from(map.contains_key("scope"))
    && map.contains_key("scope")
    && map.keys().all(|k| k == "scope" || present_axes.contains(k.as_str()));
  let scope_ok = meaningful(map.get("scope"));
  if present_axes.is_empty() || !keys_ok || !scope_ok {
    return Err("expected at least one verification axis and a non-empty scope".into());
  }
  let mut has_duplicates = false;
  for axis in AXES {
    let Some(raw_refs) = map.get(axis) else { continue };
    let Some(items) = raw_refs.as_array() else {
      return Err(format!("{axis} requires a non-empty list of references"));
    };
    if items.is_empty() {
      return Err(format!("{axis} requires a non-empty list of references"));
    }
    let mut refs = Vec::with_capacity(items.len());
    let mut seen = BTreeSet::new();
    for item in items {
      let Some(s) = item.as_str() else {
        return Err(format!("{axis} requires a non-empty list of references"));
      };
      if s.trim().is_empty() {
        return Err(format!("{axis} requires a non-empty list of references"));
      }
      if !seen.insert(s) {
        has_duplicates = true;
      }
      refs.push(s.to_owned());
    }
    if has_duplicates {
      return Err(format!("{axis} contains duplicate references"));
    }
    axes.push((axis.to_owned(), refs));
  }
  if !validate_evidence_profile(axes.len() as u32, scope_ok, keys_ok, true, has_duplicates) {
    return Err("expected at least one verification axis and a non-empty scope".into());
  }
  Ok(Profile { axes, exclusion: None, priority: None })
}

pub(super) fn load_profiles(root: &Path, errors: &mut Vec<String>) -> Result<BTreeMap<String, Profile>, String> {
  let path = root.join(PROFILES);
  let text = fs::read_to_string(&path).map_err(|e| format!("{}: {e}", path.display()))?;
  let parsed = parse_unique_json(&text)?;
  let Some(map) = parsed.as_object() else {
    return Err(format!("{PROFILES}: expected an object with profile IDs"));
  };
  let mut profiles = BTreeMap::new();
  for (name, entry) in map {
    let parsed_profile = if !is_profile_id(name) { Err("invalid profile ID".into()) } else { parse_profile(entry) };
    match parsed_profile {
      | Ok(profile) => {
        profiles.insert(name.clone(), profile);
      },
      | Err(error) => {
        errors.push(format!("[INVALID_PROFILE] {PROFILES}: {name}: {error}"));
      },
    }
  }
  Ok(profiles)
}

fn sha256_hex(bytes: &[u8]) -> String {
  format!("{:x}", Sha256::digest(bytes))
}

fn load_baseline(root: &Path) -> Result<BTreeSet<String>, String> {
  let path = root.join(BASELINE);
  let raw = fs::read(&path).map_err(|e| format!("{}: {e}", path.display()))?;
  let matches = !raw.is_empty() && sha256_hex(&raw) == BASELINE_SNAPSHOT_HASH;
  if !baseline_snapshot_valid(raw.is_empty(), matches) {
    return Err(format!("{BASELINE}: initial gap snapshot changed. Restore the snapshot and update {LEDGER}."));
  }
  let text = String::from_utf8(raw).map_err(|e| format!("{BASELINE}: {e}"))?;
  Ok(text.lines().map(str::to_owned).collect())
}

fn exclusion_error_message(error: ExclusionError) -> &'static str {
  match error {
    | ExclusionError::NotInBaseline => {
      "baseline-gap is reserved for the initial inventory. Add verification or a justified exclusion"
    },
    | ExclusionError::NotNamespaceOrReexport => "reexport-facade requires a namespace or a re-export declaration",
    | ExclusionError::NotTestkitApi => "test-harness requires an API from a testkit crate",
  }
}

fn exclusion_context(api: &str, legacy: &BTreeSet<String>) -> ExclusionContext {
  let head = api.split_once('(').map_or(api, |(h, _)| h);
  let is_testkit_api = TESTKITS.iter().any(|crate_prefix| head.contains(&format!(" {crate_prefix}")));
  ExclusionContext {
    in_legacy_baseline: legacy.contains(&sha256_hex(api.as_bytes())),
    is_namespace_or_reexport: api.starts_with("pub mod ") || api.starts_with("pub use "),
    is_testkit_api,
  }
}

pub(super) fn check_entries(
  root: &Path,
  inventory: &Inventory,
  rows: &BTreeMap<String, (usize, String)>,
  profiles: &BTreeMap<String, Profile>,
  errors: &mut Vec<String>,
) -> Result<BTreeMap<String, usize>, String> {
  let mut counts: BTreeMap<String, usize> = BTreeMap::new();
  for (api, locs) in inventory {
    if !rows.contains_key(api) {
      let locations = locs.iter().map(|(p, l)| format!("{p}:{l}")).collect::<Vec<_>>().join(", ");
      errors.push(format!("[UNREGISTERED_API] {locations}: `{api}`. Add this API and a profile ID to {LEDGER}."));
    }
  }
  for (api, (line, _)) in rows {
    if !inventory.contains_key(api) {
      errors.push(format!("[STALE_API] {LEDGER}:{line}: `{api}` no longer exists. Remove or update this row."));
    }
  }
  let legacy = load_baseline(root)?;
  for (api, (line, name)) in rows {
    if !inventory.contains_key(api) {
      continue;
    }
    let profile = profiles.get(name);
    let exclusion_check = profile
      .and_then(|p| p.exclusion.as_ref())
      .and_then(|(kind, _)| validate_exclusion_for_api(*kind, exclusion_context(api, &legacy)));
    let fact = EntryFact {
      in_inventory: true,
      in_ledger: true,
      profile_known: profile.is_some(),
      is_excluded: profile.is_some_and(|p| p.exclusion.is_some()),
      exclusion_valid: exclusion_check.is_none(),
    };
    match classify_entry(fact) {
      | Some(EntryVerdict::UnknownProfile) => {
        errors.push(format!("[UNKNOWN_PROFILE] {LEDGER}:{line}: `{api}` requires profile `{name}` in {PROFILES}."));
      },
      | Some(EntryVerdict::InvalidExclusion) => {
        let (_, raw) = profile.and_then(|p| p.exclusion.as_ref()).expect("excluded profile");
        let problem = exclusion_error_message(exclusion_check.expect("exclusion error"));
        errors.push(format!("[INVALID_EXCLUSION] {LEDGER}:{line}: `{api}` ({raw}): {problem}."));
      },
      | Some(EntryVerdict::Verified) => {
        *counts.entry("verified".to_owned()).or_default() += 1;
        if let Some(p) = profile {
          for (axis, _) in &p.axes {
            *counts.entry(axis.clone()).or_default() += 1;
          }
        }
      },
      | Some(EntryVerdict::Excluded) => {
        if let Some(p) = profile {
          if let Some((_, raw)) = &p.exclusion {
            *counts.entry(raw.clone()).or_default() += 1;
          }
          if let Some(priority) = p.priority {
            *counts.entry(format!("priority-{priority}")).or_default() += 1;
          }
        }
      },
      | Some(EntryVerdict::UnregisteredApi | EntryVerdict::StaleApi) | None => {},
    }
  }
  Ok(counts)
}
