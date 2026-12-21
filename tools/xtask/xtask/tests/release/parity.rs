// SPDX-License-Identifier: Apache-2.0
use std::{fs, path::PathBuf, process::Command};

use serde_json::{json, Value};

use super::{git, history, tagged, History};

fn release_gate_script() -> PathBuf {
  PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../../.github/release-gate.py")
}

struct GateOutcome {
  ok:     bool,
  stdout: String,
}

fn git_raw(root: &std::path::Path, args: &[&str]) -> String {
  let o = Command::new("git").current_dir(root).args(args).output().unwrap();
  assert!(o.status.success(), "{:?}", o);
  String::from_utf8(o.stdout).unwrap()
}

fn run_release_gate(h: &History, sha: &str, mode: &str, tag: Option<&str>, remote_tags: &str) -> GateOutcome {
  let dir = h.root.join("gate-inputs");
  fs::create_dir_all(&dir).unwrap();
  let parent_sha = git(&h.root, &["rev-parse", &format!("{sha}^1")]);
  let parent_toml = git_raw(&h.root, &["cat-file", "blob", &format!("{parent_sha}:Cargo.toml")]);
  let current_toml = git_raw(&h.root, &["cat-file", "blob", &format!("{sha}:Cargo.toml")]);
  let parent_lock = git_raw(&h.root, &["cat-file", "blob", &format!("{parent_sha}:Cargo.lock")]);
  let current_lock = git_raw(&h.root, &["cat-file", "blob", &format!("{sha}:Cargo.lock")]);
  let changed = git(&h.root, &["diff-tree", "--no-commit-id", "--name-only", "-r", &parent_sha, sha]);
  let version = current_toml
    .lines()
    .find_map(|line| line.strip_prefix("version = \"").and_then(|rest| rest.strip_suffix('"')))
    .unwrap_or("1.0.1");
  let root = h.root.to_str().unwrap();
  let core_id = format!("core {version}");
  let private_id = format!("private {version}");
  let metadata = json!({
    "workspace_root": root,
    "workspace_members": [core_id, private_id],
    "packages": [
      {
        "id": format!("core {version}"),
        "name": "core",
        "version": version,
        "manifest_path": format!("{root}/crates/core/Cargo.toml"),
        "targets": [{"kind": ["lib"]}]
      },
      {
        "id": format!("private {version}"),
        "name": "private",
        "version": version,
        "manifest_path": format!("{root}/crates/private/Cargo.toml"),
        "targets": [{"kind": ["bin"]}]
      }
    ]
  });
  let pulls = json!([{
    "number": 766,
    "merged_at": "2026-12-16T00:00:00Z",
    "merge_commit_sha": sha,
    "base": {"ref": "main"},
    "head": {"ref": format!("release/v{version}"), "repo": {"full_name": "fraktor-io/fraktor-rs"}},
    "whole_diff": {
      "files": changed.lines().filter(|l| !l.is_empty()).collect::<Vec<_>>(),
      "before": parent_toml,
      "after": current_toml,
      "before_lock": parent_lock,
      "after_lock": current_lock
    }
  }]);

  let write_file = |name: &str, body: &str| {
    let p = dir.join(name);
    fs::write(&p, body).unwrap();
    p
  };
  let parents_path = write_file("parents.txt", "1\n");
  let parent_ver_path = write_file("parent-Cargo.toml", &parent_toml);
  let cur_ver_path = write_file("current-Cargo.toml", &current_toml);
  let changed_path = write_file("changed.txt", &format!("{changed}\n"));
  let pulls_path = write_file("pulls.json", &pulls.to_string());
  let tags_path = write_file("tags.txt", remote_tags);
  let meta_path = write_file("metadata.json", &metadata.to_string());
  let parent_lock_path = write_file("parent-Cargo.lock", &parent_lock);
  let cur_lock_path = write_file("current-Cargo.lock", &current_lock);

  let mut cmd = Command::new("python3");
  cmd
    .arg(release_gate_script())
    .args(["check", "--mode", mode, "--repository", "fraktor-io/fraktor-rs", "--sha", sha])
    .arg("--parents")
    .arg(&parents_path)
    .arg("--parent-version")
    .arg(&parent_ver_path)
    .arg("--version-file")
    .arg(&cur_ver_path)
    .arg("--changed-files")
    .arg(&changed_path)
    .arg("--pulls")
    .arg(&pulls_path)
    .arg("--remote-tags")
    .arg(&tags_path)
    .args(["--on-main", "true"])
    .arg("--metadata")
    .arg(&meta_path)
    .arg("--allow-cargo-lock")
    .arg("--parent-lock")
    .arg(&parent_lock_path)
    .arg("--lock-file")
    .arg(&cur_lock_path);
  if let Some(t) = tag {
    cmd.args(["--tag", t]);
  }
  let out = cmd.output().unwrap();
  GateOutcome { ok: out.status.success(), stdout: String::from_utf8(out.stdout).unwrap().trim().to_owned() }
}

fn input_at(h: &History, tip: &str, refs: &str, known: Value) -> Value {
  h.save("history.json", &history(&[]));
  h.save("preflight.json", &json!({"refs": refs}));
  json!({
    "eventBefore": tip,
    "main": tip,
    "refs": refs,
    "pages": [{"page": 1, "next": null, "items": []}],
    "total": 0,
    "known": known,
    "finalRefs": refs
  })
}

#[test]
fn parity_with_prior_release_gate_on_identical_inputs() {
  let h = History::new();
  let bump_refs = format!("{}\trefs/heads/main\n", h.bump);

  // 1. Fresh bump at HEAD: both nominate v1.0.1 for tagging.
  let fresh = input_at(&h, &h.bump, &bump_refs, json!([]));
  let xtask_tag = h.invoke(&fresh, &["tag"]);
  let prior_tag = run_release_gate(&h, &h.bump, "tag", None, "");
  assert_eq!(xtask_tag, format!("tag {}", h.bump));
  assert!(prior_tag.ok && prior_tag.stdout == "v1.0.1");

  // 2. Reserved tag pointing at bump: both skip re-tagging and allow publish.
  let tag_line = format!("{}\trefs/tags/v1.0.1\n", h.bump);
  let reserved_input = tagged(&h, false);
  assert_eq!(h.invoke(&reserved_input, &["tag"]), "none");
  let prior_retag = run_release_gate(&h, &h.bump, "tag", None, &tag_line);
  assert!(prior_retag.ok && prior_retag.stdout.is_empty());

  assert_eq!(h.invoke(&reserved_input, &["publish", &h.bump]), format!("publish {}", h.bump));
  let prior_pub = run_release_gate(&h, &h.bump, "publish", Some("v1.0.1"), &tag_line);
  assert!(prior_pub.ok && prior_pub.stdout == "v1.0.1");

  // 3. Conflicting tag pointing at wrong commit: both reject tag and publish.
  let wrong_tag = format!("{}\trefs/tags/v1.0.1\n", h.base);
  let mut bad = tagged(&h, false);
  bad["refs"] = json!(format!("{}\trefs/heads/main\n{wrong_tag}", h.tip));
  bad["finalRefs"] = bad["refs"].clone();
  h.save("preflight.json", &bad);
  assert_eq!(h.invoke(&bad, &["tag"]), "reject");
  assert_eq!(h.invoke(&bad, &["publish", &h.bump]), "reject");
  assert!(!run_release_gate(&h, &h.bump, "tag", None, &wrong_tag).ok);
  assert!(!run_release_gate(&h, &h.bump, "publish", Some("v1.0.1"), &wrong_tag).ok);

  // 4. Superseded run (tip advances past untagged bump with unchanged version):
  // prior gate at HEAD drops the pending bump; xtask preserves `tag <bump>`.
  let prior_superseded = run_release_gate(&h, &h.tip, "tag", None, "");
  assert!(prior_superseded.ok && prior_superseded.stdout.is_empty());
  assert_eq!(h.invoke(&h.input(), &["tag"]), format!("tag {}", h.bump));
}

#[test]
fn parity_rejects_crlf_and_downgrade_in_both_paths() {
  let mut h = History::new();
  let crlf_sha = h.commit("1.0.2", "\r\n");
  h.tip = crlf_sha.clone();
  assert_eq!(h.invoke(&h.input(), &["tag"]), "reject");
  assert!(!run_release_gate(&h, &crlf_sha, "tag", None, "").ok);

  let mut h2 = History::new();
  let prior_101 = h2.tip.clone();
  let downgrade_sha = h2.commit("1.0.0", "\n");
  h2.tip = downgrade_sha.clone();
  assert_eq!(h2.invoke_with_anchor(&h2.input(), &["tag"], &prior_101), "reject");
  assert!(!run_release_gate(&h2, &downgrade_sha, "tag", None, "").ok);
}
