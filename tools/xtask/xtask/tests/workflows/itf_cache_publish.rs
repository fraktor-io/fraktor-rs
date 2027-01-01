// SPDX-License-Identifier: Apache-2.0
//! Each weakened form of itf-cache-publish.yml is rejected for its own reason (#4112).

use std::{fs, path::Path, process::Command, thread};

use serde_json::{json, Value};

use super::{copy_workflow_repo, ROOT};

const FILE: &str = ".github/workflows/itf-cache-publish.yml";

fn step<'a>(doc: &'a mut Value, job: &str, name: &str) -> &'a mut Value {
  let steps = doc["jobs"][job]["steps"].as_array_mut().unwrap();
  steps.iter_mut().find(|step| step["name"].as_str().is_some_and(|found| found.starts_with(name))).unwrap()
}

fn replace(value: &mut Value, from: &str, to: &str) {
  let text = value.as_str().unwrap();
  assert!(text.contains(from), "{from} is not in {text}");
  *value = json!(text.replace(from, to));
}

/// Puts the step that masks the address behind the one that uses the keys.
fn mask_late(doc: &mut Value, job: &str) {
  let steps = doc["jobs"][job]["steps"].as_array_mut().unwrap();
  let at = steps.iter().position(|step| step["name"] == "Mask the bucket address").unwrap();
  steps.swap(at, at + 1);
}

/// What was changed, the change, and a part of the error that it must cause.
type Case = (&'static str, fn(&mut Value), &'static str);

const SECRET: &str = "${{ secrets.ITF_CACHE_S3_RW_ACCESS_KEY_ID }}";

const CASES: &[Case] = &[
  ("a pull request starts it", |d| d["on"]["pull_request"] = json!(null), "pull_request must not start"),
  ("any branch starts it", |d| d["on"]["push"]["branches"] = json!(["main", "next"]), "the triggers"),
  ("wide permissions", |d| d["permissions"] = json!({ "contents": "write" }), "the triggers, the permissions"),
  ("a shared environment variable", |d| d["env"] = json!({ "A": "b" }), "the top-level keys changed"),
  ("one group for all pushes", |d| d["concurrency"]["group"] = json!("itf-cache"), "lacks github.sha"),
  ("another group", |d| d["concurrency"]["group"] = json!("x-${{ github.sha }}"), "differs from MAIN_PUSH_GROUPS"),
  ("a new push cancels", |d| d["concurrency"]["cancel-in-progress"] = json!(true), "MAIN_PUSH_CANCEL"),
  ("a new job", |d| d["jobs"]["extra"] = d["jobs"]["snapshot"].clone(), "has no reviewed contract"),
  (
    "no branch guard",
    |d| replace(&mut d["jobs"]["publish-s3"]["if"], " && github.ref == 'refs/heads/main'", ""),
    "publish-s3: its guard",
  ),
  (
    "no repository guard",
    |d| replace(&mut d["jobs"]["publish-mirror"]["if"], "github.repository == 'fraktor-io/fraktor-rs' && ", ""),
    "publish-mirror: its guard",
  ),
  (
    "no environment",
    |d| drop(d["jobs"]["publish-s3"].as_object_mut().unwrap().remove("environment")),
    "publish-s3: its guard, runner, environment",
  ),
  ("another runner", |d| d["jobs"]["round-trip-s3"]["runs-on"] = json!("ubuntu-latest"), "round-trip-s3 must run on"),
  (
    "the write keys and the release",
    |d| d["jobs"]["publish-s3"]["permissions"] = json!({ "contents": "write" }),
    "publish-s3: its guard, runner, environment, permissions",
  ),
  (
    "a write key beside the release",
    |d| step(d, "publish-mirror", "Create the prerelease")["env"] = json!({ "KEY": SECRET }),
    "publish-mirror: it may read only its reviewed secrets",
  ),
  (
    "a write key in the round trip",
    |d| step(d, "round-trip-s3", "Fetch every trace")["env"]["KEY"] = json!(SECRET),
    "round-trip-s3: it may read only its reviewed secrets",
  ),
  (
    "the address in the public round trip",
    |d| {
      step(d, "round-trip-mirror", "Fetch every trace")["env"] =
        json!({ "ITF_CACHE_S3_ENDPOINT": "${{ secrets.ITF_CACHE_S3_ENDPOINT }}" })
    },
    "round-trip-mirror: it may read only its reviewed secrets",
  ),
  (
    "every secret at once",
    |d| step(d, "publish-s3", "Upload the missing")["env"]["ALL"] = json!("${{ toJSON(secrets) }}"),
    "only by a literal name",
  ),
  (
    "a checkout beside the release",
    |d| {
      let checkout = d["jobs"]["snapshot"]["steps"][0].clone();
      d["jobs"]["publish-mirror"]["steps"].as_array_mut().unwrap().insert(0, checkout);
    },
    "publish-mirror: it may use only its reviewed actions",
  ),
  ("no mask before the keys", |d| mask_late(d, "publish-s3"), "publish-s3: it must mask the address"),
  ("no mask before the read keys", |d| mask_late(d, "round-trip-s3"), "round-trip-s3: it must mask the address"),
  (
    "the host stays visible",
    |d| replace(&mut step(d, "publish-s3", "Mask")["run"], " \"$host\"", ""),
    "publish-s3: it must mask the address",
  ),
  (
    "a build with the keys",
    |d| {
      let keys = step(d, "publish-s3", "Upload the missing")["env"].clone();
      let steps = d["jobs"]["publish-s3"]["steps"].as_array_mut().unwrap();
      steps.push(json!({ "run": "cargo build", "env": keys }));
    },
    "publish-s3: it must mask the address of the bucket before any other step gets a secret",
  ),
  (
    "the keys for later steps",
    |d| replace(&mut step(d, "publish-s3", "Mask")["run"], "done", "done\necho A=b >> \"$GITHUB_ENV\""),
    "no step may write GITHUB_ENV",
  ),
  (
    "a failure that is ignored",
    |d| step(d, "round-trip-mirror", "Fetch every trace")["continue-on-error"] = json!(true),
    "continue on an error",
  ),
  (
    "no negative control",
    |d| replace(&mut step(d, "round-trip-s3", "A fetch without")["run"], "negative-control", "mirror"),
    "round-trip-s3: its `xtask itf-cache` commands changed",
  ),
  (
    "blobs without their shard",
    |d| replace(&mut step(d, "round-trip-s3", "Fetch one of 30")["run"], " --shard 1/30", ""),
    "round-trip-s3: its `xtask itf-cache` commands changed",
  ),
  (
    "a full release",
    |d| replace(&mut step(d, "publish-mirror", "Create the prerelease")["run"], "--prerelease", "--latest"),
    "as a prerelease",
  ),
  (
    "an asset that is replaced",
    |d| {
      replace(
        &mut step(d, "publish-mirror", "Upload the snapshot")["run"],
        "upload \"$RELEASE_TAG\"",
        "upload --clobber \"$RELEASE_TAG\"",
      )
    },
    "neither replace an asset",
  ),
  ("fewer generations", |d| step(d, "publish-mirror", "Delete all but")["env"]["KEEP"] = json!("30"), "the newest 300"),
  (
    "a cleanup without an upload",
    |d| step(d, "publish-mirror", "Delete all but")["if"] = json!("always()"),
    "only after an upload",
  ),
  (
    "a cleanup before the upload",
    |d| d["jobs"]["publish-mirror"]["steps"].as_array_mut().unwrap().swap(2, 3),
    "only after an upload",
  ),
  (
    "a second upload",
    |d| {
      let upload = step(d, "publish-mirror", "Upload the snapshot").clone();
      d["jobs"]["publish-mirror"]["steps"].as_array_mut().unwrap().push(upload);
    },
    "only after an upload",
  ),
  (
    "an octal number of generations",
    |d| step(d, "publish-mirror", "Delete all but")["env"]["KEEP"] = json!("0300"),
    "the newest 300",
  ),
  ("a container", |d| d["jobs"]["publish-s3"]["container"] = json!("ubuntu"), "publish-s3: its guard"),
  ("an empty need", |d| d["jobs"]["snapshot"]["needs"] = json!(null), "snapshot: its guard"),
  (
    "another secret",
    |d| step(d, "snapshot", "Write the snapshot")["env"]["TOKEN"] = json!("${{ secrets.ITF_CACHE_S3_RW }}"),
    "snapshot: it may read only its reviewed secrets",
  ),
  (
    "a job with another name",
    |d| {
      let jobs = d["jobs"].as_object_mut().unwrap();
      let job = jobs.remove("round-trip-mirror").unwrap();
      jobs.insert("round-trip".into(), job);
    },
    "a job is missing",
  ),
  (
    "overlapping cleanups",
    |d| drop(d["jobs"]["publish-mirror"].as_object_mut().unwrap().remove("concurrency")),
    "publish-mirror: its guard",
  ),
];

fn check(root: &Path) -> (bool, String) {
  let output = Command::new(env!("CARGO_BIN_EXE_xtask")).current_dir(root).arg("check-workflows").output().unwrap();
  (output.status.success(), String::from_utf8_lossy(&output.stderr).into_owned())
}

#[test]
fn each_weakened_publish_workflow_is_rejected() {
  let original: Value = pr_signal_yaml::parse(&fs::read(Path::new(ROOT).join(FILE)).unwrap()).unwrap();
  let judge = |edit: &dyn Fn(&mut Value)| {
    let (root, mut doc) = (copy_workflow_repo(Path::new(ROOT)), original.clone());
    edit(&mut doc);
    fs::write(root.path().join(FILE), doc.to_string()).unwrap();
    check(root.path())
  };
  let (passed, error) = judge(&|_| ());
  assert!(passed, "{error}");
  let judge = &judge;
  thread::scope(|scope| {
    for part in CASES.chunks(CASES.len().div_ceil(4)) {
      scope.spawn(move || {
        for (case, edit, reason) in part {
          let (passed, error) = judge(edit);
          assert!(!passed && error.contains(reason), "{case}: expected {reason:?}, got: {error}");
        }
      });
    }
  });
}
