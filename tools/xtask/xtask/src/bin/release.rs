// SPDX-License-Identifier: Apache-2.0
#[path = "release/capture.rs"]
mod capture;
#[path = "release/lock.rs"]
mod lock;
use std::{collections::BTreeMap, io, process::Command};

use semver::Version;
use serde_json::Value;
use xtask_release_domain::{completed, dependency_allowed, eligible, evidence, oldest, ordered, Decision};

type Check<T> = Result<T, &'static str>;
fn git(args: &[&str]) -> Check<String> {
  let out = Command::new("git")
    .arg("--no-replace-objects")
    .args(args)
    .env("GIT_NO_LAZY_FETCH", "1")
    .output()
    .map_err(|_| "git unavailable")?;
  if !out.status.success() {
    return Err("missing Git evidence");
  }
  String::from_utf8(out.stdout).map_err(|_| "non-UTF8 blob")
}
fn oid(s: &str) -> Check<&str> {
  if s.len() == 40
    && s.bytes().all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    && s.bytes().any(|b| b != b'0')
  {
    Ok(s)
  } else {
    Err("invalid object ID")
  }
}
fn version(sha: &str) -> Check<Version> {
  let blob = git(&["cat-file", "blob", &format!("{sha}:Cargo.toml")])?;
  if blob.contains('\r') || blob.starts_with('\u{feff}') {
    return Err("invalid manifest bytes");
  }
  let doc = toml_edit::Document::parse(&blob).map_err(|_| "invalid TOML")?;
  let item =
    doc.get("workspace").and_then(|w| w.get("package")).and_then(|p| p.get("version")).ok_or("missing version")?;
  let value = item.as_str().ok_or("invalid version")?;
  let start = item.span().ok_or("missing span")?.start;
  let line = blob[..start].rfind('\n').map_or(0, |i| i + 1);
  if blob[line..].split('\n').next() != Some(&format!("version = \"{value}\""))
    || blob[..line].lines().rev().find(|l| l.trim_start().starts_with('[')) != Some("[workspace.package]")
  {
    return Err("noncanonical version");
  }
  let parsed = Version::parse(value).map_err(|_| "invalid version")?;
  if !parsed.build.is_empty() {
    return Err("build metadata");
  }
  Ok(parsed)
}
fn refs(raw: &str) -> Check<BTreeMap<&str, &str>> {
  let mut map = BTreeMap::new();
  for line in raw.split_terminator('\n') {
    let (sha, name) = line.split_once('\t').ok_or("invalid ref")?;
    if name != "refs/heads/main"
      && (!name.starts_with("refs/tags/v") || name.len() <= 11 || name.contains(char::is_whitespace))
    {
      return Err("unexpected ref");
    }
    if map.insert(name, oid(sha)?).is_some() {
      return Err("duplicate ref");
    }
  }
  for key in map.keys() {
    if let Some(tag) = key.strip_suffix("^{}") {
      if !map.contains_key(tag) {
        return Err("orphan peeled tag");
      }
    }
  }
  Ok(map)
}
fn verified(r: &Value, sha: &str, v: &Version, receipt: &Value) -> bool {
  let bot = "github-actions[bot]";
  let Some(items) = r["assets"].as_array() else {
    return false;
  };
  if items.iter().any(|a| !a["name"].is_string()) {
    return false;
  }
  let mut files = items.iter().filter(|a| a["name"] == "release-manifest.json");
  let Some(a) = files.next() else { return false };
  completed(
    r["draft"] == false && r["prerelease"] == false,
    r["author"]["login"] == bot,
    files.next().is_none(),
    a["label"] == sha,
    a["state"] == "uploaded" && a["uploader"]["login"] == bot && manifest_ok(a, sha, v, receipt).is_ok(),
  )
}
fn history(base: &str, tip: &str) -> Check<Vec<(String, Version)>> {
  for id in [base, tip] {
    if git(&["cat-file", "-t", id])?.trim() != "commit" {
      return Err("expected commit");
    }
  }
  let mut prev = version(base)?;
  let mut changes = Vec::new();
  if base == tip {
    return Ok(changes);
  }
  let list = git(&["rev-list", "--first-parent", "--reverse", &format!("{base}..{tip}")])?;
  let first = oid(list.lines().next().ok_or("empty history")?)?;
  if list.lines().last() != Some(tip) || git(&["rev-parse", &format!("{first}^1")])?.trim() != base {
    return Err("not first-parent");
  }
  for sha in list.lines() {
    let next = version(oid(sha)?)?;
    if next != prev {
      if !ordered(next.pre.is_empty(), next > prev) {
        return Err("unordered version");
      }
      lock::verify(sha, &prev.to_string(), &next.to_string())?;
      changes.push((sha.to_owned(), next.clone()));
      prev = next;
    }
  }
  Ok(changes)
}
fn field<'a>(v: &'a Value, name: &str) -> Check<&'a str> {
  v[name].as_str().ok_or("missing string")
}
fn digest(raw: &str) -> String {
  use sha2::{Digest, Sha256};
  format!("{:x}", Sha256::digest(raw.as_bytes()))
}
fn manifest_ok(asset: &Value, sha: &str, v: &Version, receipt: &Value) -> Check<()> {
  for (name, sum) in manifest_order(field(asset, "body")?, sha, v, field(receipt, "digest")?)? {
    if capture::archive(&name, &v.to_string())? != sum {
      return Err("invalid crate evidence");
    }
  }
  Ok(())
}
fn manifest_order(raw: &str, sha: &str, v: &Version, expected: &str) -> Check<Vec<(String, String)>> {
  let mut ordered = Vec::new();
  let body: Value = serde_json::from_str(raw).map_err(|_| "invalid manifest")?;
  let lock = git(&["cat-file", "blob", &format!("{sha}:Cargo.lock")])?;
  if expected != digest(raw) || body["version"] != v.to_string() || body["cargo_lock_sha256"] != digest(&lock) {
    return Err("manifest identity");
  }
  let crates = body["crates"].as_object().ok_or("no crates")?;
  let mut seen = std::collections::BTreeSet::new();
  for layer in body["layers"].as_array().ok_or("no layers")? {
    let group = layer.as_array().filter(|g| !g.is_empty()).ok_or("empty layer")?;
    for name in group {
      let name = name.as_str().filter(|s| !s.is_empty()).ok_or("invalid crate")?;
      let sum = crates.get(name).and_then(Value::as_str).ok_or("unknown crate")?;
      if !seen.insert(name) || !hash(sum) {
        return Err("invalid crate evidence");
      }
      ordered.push((name.to_owned(), sum.to_owned()));
    }
  }
  if seen.is_empty()
    || seen.len() != crates.len()
    || lock::public_names(sha)?.iter().map(String::as_str).collect::<std::collections::BTreeSet<_>>() != seen
  {
    return Err("missing crate");
  }
  Ok(ordered)
}
fn hash(s: &str) -> bool {
  s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}
fn pages(input: &Value) -> Check<Vec<&Value>> {
  let pages = input["pages"].as_array().filter(|p| !p.is_empty()).ok_or("no release response")?;
  let mut rows = vec![];
  for (i, page) in pages.iter().enumerate() {
    let last = i + 1 == pages.len();
    if page["page"].as_u64() != Some(i as u64 + 1)
      || page.get("next").is_none()
      || (if last { !page["next"].is_null() } else { page["next"].as_u64() != Some(i as u64 + 2) })
    {
      return Err("incomplete pages");
    }
    let items = page["items"].as_array().ok_or("missing page body")?;
    if (!last && items.is_empty()) || items.iter().any(|r| !r.is_object()) {
      return Err("invalid page");
    }
    rows.extend(items);
  }
  if input["total"].as_u64() != Some(rows.len() as u64) {
    return Err("release count mismatch");
  }
  Ok(rows)
}
fn facts(
  input: &Value,
  changes: &[(String, Version)],
  map: &BTreeMap<&str, &str>,
) -> Check<Vec<xtask_release_domain::Evidence>> {
  let releases = pages(input)?;
  if releases.iter().any(|r| !r["tag_name"].is_string()) {
    return Err("invalid release");
  }
  capture::receipts(input)?;
  let mut known = BTreeMap::new();
  for r in input["known"].as_array().ok_or("no receipt inventory")? {
    if known.insert(field(r, "tag")?, r).is_some() {
      return Err("duplicate receipt");
    }
  }
  let mut result = vec![];
  for (sha, v) in changes {
    let tag = format!("v{v}");
    let name = format!("refs/tags/{tag}");
    let target = map.get(format!("{name}^{{}}").as_str()).or_else(|| map.get(name.as_str())).copied();
    let mut found = releases.iter().filter(|r| r["tag_name"] == tag);
    let record = found.next();
    let receipt = known.remove(tag.as_str());
    if receipt.is_some_and(|r| r["sha"] != *sha) || target.is_some() != receipt.is_some() {
      return Err("missing or stale receipt");
    }
    let done = match (record, receipt) {
      | (Some(r), Some(k)) if k["state"] == "completed" => verified(r, sha, v, k) && found.next().is_none(),
      | (None, Some(k)) if k["state"] != "reserved" || k.get("digest").is_some() => return Err("completion lost"),
      | (Some(_), _) => return Err("release lacks completed receipt"),
      | _ => false,
    };
    result.push(evidence(target.is_some(), target == Some(sha.as_str()), record.is_some(), done))
  }
  if !known.is_empty() {
    return Err("unknown receipt");
  }
  Ok(result)
}
fn select(input: &Value, mode: &str, candidate: Option<&str>) -> Check<String> {
  let anchor = std::env::var("RELEASE_BASE_SHA").map_err(|_| "missing audited base")?;
  let tip = oid(field(input, "main")?)?;
  let map = refs(field(input, "refs")?)?;
  let changes = history(oid(&anchor)?, tip)?;
  let entries = facts(input, &changes, &map)?;
  let preflight = capture::read("preflight.json")?;
  let current = refs(field(&preflight, "refs")?)? == map
    && map.get("refs/heads/main") == Some(&tip)
    && refs(field(input, "finalRefs")?)? == map;
  let (decision, index) = oldest(current, &entries);
  let verb = match decision {
    | Decision::Reject => return Err("conflicting or stale evidence"),
    | Decision::Advance => return Ok("none".into()),
    | Decision::Tag => "tag",
    | Decision::Publish => "publish",
  };
  let sha = &changes[index].0;
  if mode != "inspect" && verb != mode {
    return Ok("none".into());
  }
  if candidate.is_some_and(|id| id != sha) {
    return Err("wrong candidate");
  }
  Ok(format!("{verb} {sha}"))
}
fn member_selected(p: &Value, root: &std::path::Path, path: &str) -> Check<bool> {
  let targets = p["targets"].as_array().ok_or("missing targets")?;
  let mut library = false;
  for t in targets {
    let kinds = t["kind"].as_array().ok_or("invalid target")?;
    library |= kinds
      .iter()
      .any(|kind| matches!(kind.as_str(), Some("lib" | "rlib" | "dylib" | "cdylib" | "staticlib" | "proc-macro")));
  }
  let publish = match p.get("publish") {
    | Some(Value::Null) => true,
    | Some(Value::Array(a)) if a.iter().all(Value::is_string) => a.iter().any(|s| s == "crates-io"),
    | _ => return Err("missing publish"),
  };
  let publish = eligible(std::path::Path::new(path).starts_with(root.join("crates")), library, publish);

  Ok(publish)
}
fn metadata_path(raw: &str) -> Check<String> {
  let path = raw.replace('\\', "/");
  let drive = matches!(path.as_bytes(), [b'a'..=b'z' | b'A'..=b'Z', b':', b'/', ..]);
  if !(path.starts_with('/') || drive) || path.split('/').any(|part| matches!(part, ".." | ".")) {
    return Err("invalid metadata path");
  }
  Ok(path)
}
fn dependencies(input: &Value) -> Check<String> {
  let workspace = metadata_path(field(input, "workspace_root")?)?;
  let root = std::path::Path::new(&workspace);
  let members = input["workspace_members"].as_array().ok_or("missing members")?;
  let packages = input["packages"].as_array().ok_or("missing packages")?;
  let mut paths = BTreeMap::new();
  for id in members {
    let mut found = packages.iter().filter(|p| p["id"] == *id);
    let p = found.next().ok_or("missing member")?;
    let manifest = metadata_path(field(p, "manifest_path")?)?;
    let path = manifest.strip_suffix("/Cargo.toml").ok_or("invalid path")?;
    if !std::path::Path::new(path).starts_with(root) {
      return Err("invalid member path");
    }
    let publish = member_selected(p, root, path)?;
    if field(p, "name")?.is_empty()
      || !id.is_string()
      || found.next().is_some()
      || paths.insert(path.to_owned(), (p, publish)).is_some()
    {
      return Err("duplicate member");
    }
  }
  if !paths.values().any(|(_, selected)| *selected) {
    return Err("no eligible library");
  }
  for (p, _) in paths.values().filter(|(_, selected)| *selected) {
    for d in p["dependencies"].as_array().ok_or("missing dependencies")? {
      check_dependency(d, &paths)?;
    }
  }
  Ok("ok".into())
}
fn check_dependency(d: &Value, paths: &BTreeMap<String, (&Value, bool)>) -> Check<()> {
  let external = match d.get("source") {
    | Some(Value::Null) => false,
    | Some(Value::String(s)) if s.starts_with("registry+") || s.starts_with("git+") || s.starts_with("sparse+") => true,
    | _ => return Err("invalid dependency source"),
  };
  if field(d, "name")?.is_empty() || (!d["path"].is_null() && !d["path"].is_string()) {
    return Err("invalid dependency");
  }
  let path = d["path"].as_str().map(metadata_path).transpose()?;
  let selected = path
    .as_deref()
    .and_then(|s| paths.get(s))
    .is_some_and(|(q, enabled)| *enabled && q["name"].is_string() && q["name"] == d["name"]);
  if !dependency_allowed(d["kind"] == "dev", external, path.is_some(), selected) {
    return Err("excluded dependency");
  }

  Ok(())
}
fn run() -> Check<String> {
  let input: Value = serde_json::from_reader(io::stdin().lock()).map_err(|_| "invalid JSON")?;
  match std::env::args().skip(1).collect::<Vec<_>>().as_slice() {
    | [] => select(&input, "inspect", None),
    | [mode] if mode == "tag" => select(&input, mode, None),
    | [mode, sha] if mode == "publish" => select(&input, mode, Some(oid(sha)?)),
    | [arg] if arg == "recovery" => recovery(&input),
    | [arg, sha] if arg == "inventory" => lock::inventory(oid(sha)?, &input),
    | [arg, sha] if arg == "graph" => {
      lock::metadata(oid(sha)?, &input)?;
      dependencies(&input)
    },
    | [arg] if arg == "dependencies" => dependencies(&input),
    | _ => Err("unexpected arguments"),
  }
}
fn main() {
  match run() {
    | Ok(out) => println!("{out}"),
    | Err(e) => {
      eprintln!("{e}");
      std::process::exit(2)
    },
  }
}

fn number(s: &Value, key: &str) -> Check<u64> {
  s[key].as_u64().ok_or("missing number")
}
fn flag(s: &Value, key: &str) -> Check<bool> {
  s[key].as_bool().ok_or("missing flag")
}
fn draft(s: &Value) -> Check<String> {
  capture::identity(s)?;
  let a = &s["approval"];
  let actor = number(a, "actor")?;
  let author = number(s, "requester")?;
  let sha = oid(field(s, "sha")?)?;
  let tag = field(s, "tag")?;
  let id = number(s, "id")?;
  let md = field(s, "digest")?;
  let bound = id > 0
    && a["id"] == id
    && a["sha"] == sha
    && a["tag"] == tag
    && hash(md)
    && a["digest"] == md
    && a["approved"] == true;
  let owned = s["draft"] == true && s["author"] == "github-actions[bot]" && s["owner"] == actor;
  if !xtask_release_domain::recoverable(owned, a["role"] == "admin", actor > 0 && author > 0 && actor != author, bound)
  {
    return Err("unverified draft");
  }
  Ok("reviewed-draft".into())
}
fn recovery(s: &Value) -> Check<String> {
  use xtask_release_domain::{preserve_pending, succeeded, unsent, within_window};
  match field(s, "stage")? {
    | "window" => Ok(
      if within_window(number(s, "now")?, number(s, "job")?, number(s, "token")?, number(s, "reserve")?) {
        "within-window"
      } else {
        "stop"
      }
      .into(),
    ),
    | "exit" if succeeded(s["status"].as_i64().ok_or("missing status")?) => Ok("success".into()),
    | "dispatch" if preserve_pending(flag(s, "pending")?, true) => Ok("preserve-first-attempt".into()),
    | "draft" => draft(s),
    | "query" => capture::reconcile(s),
    | stage @ ("package-failed" | "response-lost") => {
      let index = number(s, "index")?;
      let started = flag(s, "started")?;
      if (stage == "response-lost") != started {
        return Err("ambiguous boundary");
      }
      match unsent(index, number(s, "count")?, flag(s, "receipt")?, started) {
        | Some(i) if started => Ok(format!("reconcile {index} unsent {i}")),
        | Some(i) => Ok(format!("unsent {i}")),
        | None => Ok("reconcile-only".into()),
      }
    },
    | _ => Err("unconfirmed operation"),
  }
}
