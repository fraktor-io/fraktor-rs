// SPDX-License-Identifier: Apache-2.0
//! Which snapshot `xtask itf-cache fetch` takes while the one of the base commit is not published
//! yet (#4258).

use std::{
  collections::BTreeMap,
  fs,
  path::{Path, PathBuf},
  process::Command,
};

use tempfile::TempDir;

use crate::{
  keep_alive::{blob_path, blobs, json, outcome, stored, KeepAlive, Reply, HEALTH},
  server::{trace_path, write_manifest},
};

fn git(dir: &Path, args: &[&str]) -> String {
  let identity = ["-c", "user.name=test", "-c", "user.email=test@example.com", "-c", "commit.gpgsign=false"];
  let output = Command::new("git").arg("-C").arg(dir).args(identity).args(args).output().expect("run git");
  assert!(output.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&output.stderr));
  String::from_utf8(output.stdout).expect("UTF-8").trim().to_owned()
}

/// A history whose commits each name some traces more than the one before.
struct History {
  dir:   TempDir,
  names: Vec<String>,
  /// The commits with the path of their snapshot in the bucket, the oldest first.
  known: Vec<(String, String)>,
}

impl History {
  fn new() -> Self {
    let dir = TempDir::new().expect("create temp dir");
    for name in ["work", "origin.git"] {
      fs::create_dir(dir.path().join(name)).expect("create directory");
    }
    git(&dir.path().join("work"), &["init", "--quiet", "--initial-branch=main"]);
    Self { dir, names: Vec::new(), known: Vec::new() }
  }

  fn work(&self) -> PathBuf {
    self.dir.path().join("work")
  }

  /// Commits a manifest with `more` new traces, and returns the snapshot of all of them.
  fn commit(&mut self, more: usize) -> Vec<u8> {
    let work = self.work();
    let first = self.names.len();
    self.names.extend((first..first + more).map(|number| format!("trace{number:04}")));
    let traces: Vec<(&str, String)> = self.names.iter().map(|name| (name.as_str(), json(name))).collect();
    write_manifest(&work, &traces);
    git(&work, &["add", "itf-cache/manifests", "package.json"]);
    git(&work, &["commit", "--quiet", "--no-verify", "--allow-empty", "-m", "traces"]);

    for (name, json) in &traces {
      fs::write(work.join(trace_path(name)), json).expect("write trace");
    }
    let archive = self.dir.path().join("snapshot.tar.zst");
    let mut push = workflow_verify::xtask_cli();
    push.args(["itf-cache", "push", "--snapshot-out"]).arg(&archive).arg("--root").arg(&work);
    let (passed, text) = outcome(&mut push);
    assert!(passed, "{text}");
    let digest = text.split_once("v1/snapshots/quint-0.35.0/").expect("the key is printed").1.trim();
    self
      .known
      .push((git(&work, &["rev-parse", "HEAD"]), format!("/fraktor-itf-cache/v1/snapshots/quint-0.35.0/{digest}")));
    fs::read(archive).expect("read snapshot")
  }

  /// A clone of the newest commit, as the checkout of CI has it, and the event of a merge group
  /// that is based on `base`.
  fn checkout(&self, base: &str, depth: &[&str]) -> (PathBuf, PathBuf) {
    let origin = self.dir.path().join("origin.git");
    git(&origin, &["init", "--quiet", "--bare", "--initial-branch=main"]);
    git(&self.work(), &["push", "--quiet", origin.to_str().expect("UTF-8 path"), "main"]);
    let (root, event) = (self.dir.path().join("checkout"), self.dir.path().join("event.json"));
    // `--depth` needs a URL.
    let url = format!("file://{}", origin.display());
    git(self.dir.path(), &[&["clone", "--quiet"], depth, &[&url, "checkout"]].concat());
    fs::create_dir_all(root.join("itf-cache/traces/demo")).expect("create directory");
    fs::write(&event, format!("{{\"merge_group\":{{\"base_sha\":\"{base}\"}}}}")).expect("write the event");
    (root, event)
  }
}

fn in_merge_group<'a>(command: &'a mut Command, event: &Path) -> &'a mut Command {
  command.env("GITHUB_EVENT_NAME", "merge_group").env("GITHUB_EVENT_PATH", event)
}

/// The path of the same snapshot on the mirror of these tests.
fn on_mirror(path: &str) -> String {
  path.replace("/fraktor-itf-cache/v1/snapshots/quint-0.35.0/", "/mirror/")
}

fn serve(objects: BTreeMap<String, Vec<u8>>) -> KeepAlive {
  KeepAlive::start(move |path| objects.get(path).map_or(Reply::Full(404, Vec::new()), |b| Reply::Full(200, b.clone())))
}

/// C1 is published. C2, on which the merge group is based, and C3, its head, are not yet. One
/// snapshot and the blobs of the two newer traces are enough.
#[test]
fn the_newest_published_ancestor_replaces_a_base_that_is_not_published() {
  let mut history = History::new();
  let first = history.commit(300);
  // A commit with the same manifests has the same snapshot, which is asked once.
  history.commit(0);
  history.commit(1);
  history.commit(0);
  history.commit(1);
  let [(_, published), _, _, (base, base_path), (_, own_path)] = history.known.as_slice() else {
    panic!("five commits: {:?}", history.known)
  };
  for depth in [&["--depth=1"][..], &["--depth=2"], &[]] {
    let (root, event) = history.checkout(base, depth);
    let commits_before = git(&root, &["rev-list", "--count", "HEAD"]);
    let objects = [(published.clone(), first.clone())].into_iter().chain(blobs(&history.names[300..]));
    let server = serve(objects.collect());
    let (passed, text) = outcome(in_merge_group(&mut server.fetch(&root), &event));
    assert!(passed && text.contains("ok (302 fetched, 0 already local)"), "{depth:?}: {text}");
    assert_eq!(stored(&root, &history.names).len(), 302, "{depth:?}");
    let mut log = server.take_log();
    log[4..].sort();
    let mut newer = [blob_path("trace0300"), blob_path("trace0301")];
    newer.sort();
    assert_eq!(log[..4], [HEALTH, own_path, base_path, published], "{depth:?}");
    assert_eq!(log[4..], newer, "{depth:?}: only what is newer than the snapshot");
    if depth.is_empty() {
      assert_eq!(git(&root, &["rev-list", "--count", "HEAD"]), commits_before, "a full clone keeps its history");
      assert_eq!(git(&root, &["rev-parse", "--is-shallow-repository"]), "false");
    }
    fs::remove_dir_all(&root).expect("remove the checkout");
  }
}

/// The mirror, which has no blobs, is asked for the same ancestors. The walk ends after 16 commits,
/// and at the first request without a response.
#[test]
fn the_walk_over_the_ancestors_ends() {
  let mut history = History::new();
  let oldest = history.commit(1);
  let older = history.commit(1);
  for _ in 0..16 {
    history.commit(1);
  }
  let (base, _) = &history.known[16];
  let (root, event) = history.checkout(base, &["--depth=1"]);
  let paths: Vec<String> = history.known.iter().rev().map(|(_, path)| on_mirror(path)).collect();
  let fetch = |server: &KeepAlive| {
    let mut command = server.fetch(&root);
    let mirror = format!("http://127.0.0.1:{}/mirror/{{manifests_sha256}}.tar.zst", server.port);
    command.env("ITF_CACHE_S3_ENDPOINT", "").args(["--mirror-url", &mirror]);
    let output = in_merge_group(&mut command, &event).output().expect("run xtask");
    (output.status.success(), String::from_utf8_lossy(&output.stderr).into_owned())
  };

  let server = serve(BTreeMap::from([(paths[17].clone(), oldest)]));
  let (passed, text) = fetch(&server);
  assert!(!passed && text.contains("18 of 18 trace(s) are missing"), "{text}");
  assert_eq!(server.take_log(), paths[..17], "the head, the base, and 15 commits before it");

  let silent = paths[3].clone();
  let server = KeepAlive::start(move |path| if path == silent { Reply::HangUp } else { Reply::Full(404, Vec::new()) });
  let (passed, text) = fetch(&server);
  assert!(!passed && text.contains(": curl: (52) "), "{text}");
  assert_eq!(server.take_log(), paths[..4], "no older snapshot after a request without a response");

  let server = serve(BTreeMap::from([(paths[16].clone(), older)]));
  let (passed, text) = fetch(&server);
  assert!(!passed && text.contains("16 of 18 trace(s) are missing"), "{text}");
  assert_eq!(server.take_log(), paths[..17]);
  assert_eq!(stored(&root, &history.names), history.names[..2]);
}
