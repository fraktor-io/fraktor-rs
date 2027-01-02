// SPDX-License-Identifier: Apache-2.0
//! How many connections `xtask itf-cache fetch` opens for its blobs, and what it does when some of
//! them fail (#4258).

use std::{
  env, fs,
  os::unix::fs::PermissionsExt,
  path::Path,
  process::Command,
  sync::atomic::{AtomicUsize, Ordering},
};

use tempfile::TempDir;

use crate::{
  keep_alive::{blob_path, blobs, json, outcome, stored, KeepAlive, Reply, HEALTH},
  server::{sha256, trace_path, write_manifest, READER},
};

/// A checkout without traces, whose manifest names `count` of them.
fn checkout(count: usize) -> (TempDir, Vec<String>) {
  let dir = TempDir::new().expect("create temp dir");
  let names: Vec<String> = (0..count).map(|number| format!("trace{number:04}")).collect();
  let traces: Vec<(&str, String)> = names.iter().map(|name| (name.as_str(), json(name))).collect();
  write_manifest(dir.path(), &traces);
  (dir, names)
}

fn is_named_missing(text: &str, name: &str) -> bool {
  text.contains(&format!("[MISSING_TRACE] `{}` ({})", trace_path(name), sha256(json(name).as_bytes())))
}

/// Puts a script with the name `curl` in front of the real one, which the script calls as
/// `real "$@"`.
fn wrap_curl(command: &mut Command, dir: &Path, script: &str) {
  let path = env::var("PATH").expect("PATH");
  let text = format!("#!/bin/sh\nreal() {{ PATH=\"$REAL_PATH\" command curl \"$@\"; }}\n{script}\n");
  let curl = dir.join("curl");
  fs::write(&curl, text).expect("write the script");
  fs::set_permissions(&curl, fs::Permissions::from_mode(0o755)).expect("make it executable");
  command.env("REAL_PATH", &path).env("PATH", format!("{}:{path}", dir.display()));
}

/// One connection serves many blobs, and a blob that the bucket lacks does not end the others. The
/// signatures go through stdin.
#[test]
fn many_blobs_share_a_few_connections() {
  let (dir, names) = checkout(80);
  let is_lacking = |name: &String| name.ends_with('3') || name.ends_with('7');
  let objects = blobs(names.iter().filter(|name| !is_lacking(name)));
  let server = KeepAlive::start(move |path| match objects.get(path) {
    | Some(body) => Reply::Full(200, body.clone()),
    | None => Reply::Full(404, b"<Error><Code>NoSuchKey</Code></Error>".to_vec()),
  });
  let tools = TempDir::new().expect("create temp dir");
  let mut command = server.fetch(dir.path());
  wrap_curl(&mut command, tools.path(), &format!("echo \"$@\" >> '{}/calls'\nreal \"$@\"", tools.path().display()));
  let (passed, text) = outcome(&mut command);

  let (lacking, present): (Vec<String>, Vec<String>) = names.iter().cloned().partition(is_lacking);
  assert_eq!((present.len(), lacking.len()), (64, 16));
  assert!(!passed && text.contains("16 of 80 trace(s) are missing: no source has them"), "{text}");
  assert_eq!(stored(dir.path(), &names), present, "{text}");
  for name in &lacking {
    let key = blob_path(name).replace("/fraktor-itf-cache/", "");
    assert!(text.contains(&format!("warning[itf-cache-fetch]: {key}: status 404")), "{name}: {text}");
    assert!(is_named_missing(&text, name), "{name}: {text}");
  }
  assert_eq!(text.matches(": status ").count(), lacking.len(), "{text}");

  let connections = server.accepted_tcp_connections();
  assert!(connections <= 8, "{connections} connections for 80 blobs and the health probe");
  let mut wanted: Vec<String> = names.iter().map(|name| blob_path(name)).chain([HEALTH.to_owned()]).collect();
  let mut asked = server.take_log();
  wanted.sort();
  asked.sort();
  assert_eq!(asked, wanted, "each object is asked once");

  let calls = fs::read_to_string(tools.path().join("calls")).expect("read the calls").to_ascii_lowercase();
  for hidden in ["authorization", "x-amz", "signature", "localhost", "http:", READER.0, READER.1] {
    assert!(!calls.contains(hidden), "an argument of curl shows {hidden}: {calls}");
  }
}

/// A transfer that breaks costs its own blob alone. `curl` reports `200` for a body that was cut
/// off, and it exits with 0 when a later transfer of the same batch passes.
#[test]
fn a_broken_transfer_costs_its_own_blob_alone() {
  let (dir, names) = checkout(30);
  let objects = blobs(&names);
  let [cut_off, hang_up, refused, failed] = [4, 9, 14, 19].map(|number: usize| names[number].clone());
  let paths = [&cut_off, &hang_up, &refused, &failed].map(|name| blob_path(name));
  let server = KeepAlive::start(move |path| match paths.iter().position(|broken| broken == path) {
    | Some(0) => Reply::CutOff(objects[path].clone()),
    | Some(1) => Reply::HangUp,
    | Some(2) => Reply::Full(403, Vec::new()),
    | Some(_) => Reply::Full(500, b"not a blob".to_vec()),
    | None => Reply::Full(200, objects[path].clone()),
  });
  let (passed, text) = outcome(&mut server.fetch(dir.path()));
  assert!(!passed && text.contains("4 of 30 trace(s) are missing: no source has them"), "{text}");
  let broken =
    [(&cut_off, ": curl: (18) "), (&hang_up, ": curl: (52) "), (&refused, ": status 403"), (&failed, ": status 500")];
  for (name, reason) in broken {
    let key = blob_path(name);
    let warning = text.lines().find(|line| line.starts_with("warning[") && line.contains(&key[19..]));
    assert!(warning.is_some_and(|line| line.contains(reason)), "{name} must fail with `{reason}`: {text}");
    assert!(is_named_missing(&text, name), "{text}");
  }
  let whole: Vec<String> = names.iter().filter(|name| broken.iter().all(|(other, _)| other != name)).cloned().collect();
  assert_eq!(stored(dir.path(), &names), whole, "{text}");
}

/// The bucket goes away in the middle. What it gave before stays, every other trace is missing, and
/// no message names the host that refuses.
#[test]
fn a_bucket_that_goes_away_leaves_only_whole_traces() {
  let (dir, names) = checkout(60);
  let (objects, given) = (blobs(&names), AtomicUsize::new(0));
  let server = KeepAlive::start(move |path| match given.fetch_add(1, Ordering::SeqCst) {
    | 0..20 => Reply::Full(200, objects[path].clone()),
    | _ => Reply::Vanish,
  });
  let (passed, text) = outcome(&mut server.fetch(dir.path()));
  let there = stored(dir.path(), &names);
  assert!((1..=20).contains(&there.len()), "{} trace(s): {text}", there.len());
  let missing = names.len() - there.len();
  assert!(!passed && text.contains(&format!("{missing} of 60 trace(s) are missing")), "{text}");
  for name in &names {
    assert_eq!(is_named_missing(&text, name), !there.contains(name), "{name}: {text}");
  }
  assert!(text.contains("curl: (7) ") && text.contains("<s3-endpoint>"), "{text}");
}

/// `curl` itself dies in the middle. Its last status may belong to no whole line, so no request
/// behind the last whole line counts as answered.
#[test]
fn a_curl_that_dies_leaves_the_rest_missing() {
  let (dir, names) = checkout(30);
  let objects = blobs(&names);
  let server = KeepAlive::start(move |path| Reply::Full(200, objects[path].clone()));
  let tools = TempDir::new().expect("create temp dir");
  let mut command = server.fetch(dir.path());
  // 10 whole lines and the start of the next one. The probe has one line and is not touched.
  wrap_curl(
    &mut command,
    tools.path(),
    "real \"$@\" | awk 'NR <= 10 { print } NR == 11 { printf \"%s\", substr($0, 1, 19) }'\nexit 56",
  );
  let (passed, text) = outcome(&mut command);
  assert!(!passed && text.contains("20 of 30 trace(s) are missing: no source has them"), "{text}");
  assert_eq!(stored(dir.path(), &names), names[..10], "{text}");
  assert!(names[10..].iter().all(|name| is_named_missing(&text, name)), "{text}");
}
