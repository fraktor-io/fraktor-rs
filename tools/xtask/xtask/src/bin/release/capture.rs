// SPDX-License-Identifier: Apache-2.0
use std::{collections::BTreeMap, fs, path::PathBuf};

use sha2::{Digest, Sha256};

use super::{field, hash, number, oid, pages, Check, Value};
fn path(name: &str) -> Check<PathBuf> {
  let base = std::env::var_os("RELEASE_CAPTURE").ok_or("missing capture directory")?;
  let path = PathBuf::from(base).join(name);
  if !path.symlink_metadata().is_ok_and(|m| m.is_file()) {
    return Err("missing captured file");
  }
  Ok(path)
}
pub(super) fn read(name: &str) -> Check<Value> {
  serde_json::from_slice(&fs::read(path(name)?).map_err(|_| "capture unavailable")?).map_err(|_| "invalid capture")
}
pub(super) fn archive(name: &str, v: &str) -> Check<String> {
  if name.is_empty()
    || !name.bytes().all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
    || semver::Version::parse(v).is_err()
  {
    return Err("bad crate identity");
  }
  let bytes = fs::read(path(&format!("{name}-{v}.crate"))?).map_err(|_| "missing archive")?;
  if bytes.is_empty() {
    return Err("empty archive");
  }
  Ok(format!("{:x}", Sha256::digest(bytes)))
}
pub(super) fn receipts(input: &Value) -> Check<()> {
  let history = read("history.json")?;
  let mut latest = BTreeMap::new();
  for r in pages(&history)? {
    let tag = field(r, "tag")?;
    let sha = oid(field(r, "sha")?)?;
    let old: Option<&Value> = latest.insert(tag, r);
    let completed = match field(r, "state")? {
      | "reserved" => false,
      | "completed" => true,
      | _ => return Err("unknown receipt state"),
    };
    let valid = xtask_release_domain::receipt_valid(
      old.is_some(),
      completed,
      r.get("digest").is_some(),
      old.is_some_and(|prev| prev["state"] == "reserved" && prev["sha"] == sha)
        && r["digest"].as_str().is_some_and(hash),
    );
    if !valid {
      return Err("invalid receipt transition");
    }
  }
  for r in input["known"].as_array().ok_or("missing known inventory")? {
    if latest.remove(field(r, "tag")?) != Some(r) {
      return Err("independent receipt mismatch");
    }
  }
  if !latest.is_empty() {
    return Err("lost receipt");
  }
  Ok(())
}
pub(super) fn reconcile(s: &Value) -> Check<String> {
  let intent = read("intent.json")?;
  let sha = oid(field(s, "sha")?)?;
  let index = number(s, "index")?;
  if field(&intent, "sha")? != sha || number(&intent, "index")? != index {
    return Err("intent mismatch");
  }
  let raw = fs::read_to_string(path("release-manifest.json")?).map_err(|_| "missing manifest")?;
  let v = super::version(sha)?;
  let plan = super::manifest_order(&raw, sha, &v, field(s, "manifestDigest")?)?;
  let slot = usize::try_from(index).map_err(|_| "invalid position")?;
  let (name, expected) = plan.get(slot).ok_or("position outside manifest")?;
  let version = v.to_string();
  if !xtask_release_domain::intent_matches(
    number(&intent, "count")? == plan.len() as u64,
    field(&intent, "name")? == name,
    field(&intent, "version")? == version,
    field(&intent, "digest")? == expected,
  ) || archive(name, &version)? != *expected
  {
    return Err("intent differs from manifest");
  }
  let observations = read("registry.json")?;
  let mut last = 0;
  let mut confirmed = false;
  for item in pages(&observations)? {
    let seq = number(item, "seq")?;
    if seq <= last || confirmed || item["name"] != *name || item["version"] != version {
      return Err("invalid query history");
    }
    last = seq;
    match number(item, "status")? {
      | 404 => continue,
      | 200 => {
        confirmed =
          xtask_release_domain::confirmed(item["sha"] == sha, item["checksum"] == *expected, item["yanked"] == false);
        if !confirmed {
          return Err("registry mismatch");
        }
      },
      | _ => return Err("query failed"),
    }
  }
  Ok(if confirmed { "confirmed-no-resend" } else { "reconcile-only" }.into())
}
pub(super) fn identity(s: &Value) -> Check<()> {
  let user = read("identity.json")?;
  let approved = read("approval.json")?;
  let draft = read("draft.json")?;
  let now = number(&user, "now")?;
  if s["approval"] != approved
    || user["id"] != approved["actor"]
    || user["role"] != "admin"
    || user["repository"] != "fraktor-io/fraktor-rs"
    || user["authenticated"] != true
    || !xtask_release_domain::fresh(number(&approved, "issued")?, now, number(&approved, "expires")?)
  {
    return Err("expired or foreign approval");
  }
  for key in ["owner", "requester", "id", "author", "draft", "sha", "tag", "digest"] {
    if draft[key] != s[key] {
      return Err("draft mismatch");
    }
  }
  Ok(())
}
