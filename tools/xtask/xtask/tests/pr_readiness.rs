// SPDX-License-Identifier: Apache-2.0
use std::{
  env, fs,
  os::unix::fs::symlink,
  path::PathBuf,
  process::Command,
  sync::{
    atomic::{AtomicUsize, Ordering},
    OnceLock,
  },
};

use serde_json::{json, Value};
use workflows_domain::contract::READY_IF;
fn sha(n: usize) -> String {
  format!("{n:040x}")
}
fn list(size: usize) -> Value {
  let rows: Vec<_> = (1..=size).map(|n| json!({"number":n,"head":{"sha":sha(n)}})).collect();
  if size == 0 {
    return json!([[]]);
  }
  json!(rows.chunks(100).collect::<Vec<_>>())
}
fn graph(size: usize) -> Value {
  let mut data = json!({"main":{"target":{"oid":sha(999)}}});
  for n in 1..=size {
    data[format!("p{n}")] = json!({"number":n,"headRefOid":sha(n),"baseRefName":"main","baseRef":{"target":{"oid":sha(999)}},"state":"OPEN","mergeable":"MERGEABLE","commits":{"nodes":[{"commit":{"oid":sha(n),"status":{"contexts":[{"context":"PR readiness","state":"SUCCESS","description":format!("#{n} No conflict, 0 unresolved review threads")}]}}}]},"reviewThreads":{"totalCount":0,"nodes":[],"pageInfo":{"hasNextPage":false}}});
  }
  json!({"data":{"repository":data}})
}
fn pr(g: &mut Value, n: usize) -> &mut Value {
  &mut g["data"]["repository"][format!("p{n}")]
}
fn block(g: &mut Value, n: usize) {
  pr(g, n)["reviewThreads"] =
    json!({"totalCount":1,"nodes":[{"id":"a","isResolved":false}],"pageInfo":{"hasNextPage":false}})
}
struct Run(PathBuf);
impl Drop for Run {
  fn drop(&mut self) {
    fs::remove_dir_all(&self.0).unwrap()
  }
}
impl Run {
  fn new(n: usize) -> Self {
    static ID: AtomicUsize = AtomicUsize::new(0);
    static GH: OnceLock<PathBuf> = OnceLock::new();
    let gh = GH.get_or_init(|| {
      let path = env::current_exe().unwrap().with_extension("mock-gh");
      assert!(Command::new("rustc")
        .args(["--edition=2021", "tests/support/gh.rs", "-o"])
        .arg(&path)
        .status()
        .unwrap()
        .success());
      path
    });
    let p = env::temp_dir().join(format!("readiness-{}-{}", std::process::id(), ID.fetch_add(1, Ordering::Relaxed)));
    fs::create_dir(&p).unwrap();
    symlink(gh, p.join("gh")).unwrap();
    let x = Self(p);
    x.set("list-default", list(n));
    x.set("graph-default", graph(n));
    x.set("post-default", json!({}));
    x
  }

  fn set(&self, name: &str, value: Value) {
    if name.starts_with("list") {
      let entries = value.as_array().unwrap().iter().flat_map(|page| page.as_array().unwrap()).collect::<Vec<_>>();
      for idx in 0..=entries.len() / 100 {
        let chunk = &entries[idx * 100..entries.len().min((idx + 1) * 100)];
        fs::write(self.0.join(format!("{name}-page{}", idx + 1)), json!(chunk).to_string()).unwrap();
      }
    }
    fs::write(self.0.join(name), value.to_string()).unwrap()
  }

  fn fail(&self, name: &str) {
    fs::write(self.0.join(name), "fail").unwrap()
  }

  fn log(&self, k: &str) -> String {
    fs::read_to_string(self.0.join(k)).unwrap_or_default()
  }

  fn run(&self, event: Value) -> bool {
    self.trigger("pull_request_target", event)
  }

  fn trigger(&self, name: &str, event: Value) -> bool {
    self.exit_code(name, event) == 0
  }

  fn exit_code(&self, name: &str, event: Value) -> i32 {
    self.exit_code_of("reconcile", name, event)
  }

  fn exit_code_of(&self, command: &str, name: &str, event: Value) -> i32 {
    self.command(command, name, event).status().unwrap().code().expect("reconcile terminated by signal")
  }

  fn command(&self, command: &str, name: &str, event: Value) -> Command {
    self.set("event", event);
    let mut process = Command::new(env!("CARGO_BIN_EXE_pr-readiness"));
    process
      .arg(command)
      .current_dir(&self.0)
      .env_clear()
      .env("PATH", &self.0)
      .env("GITHUB_REPOSITORY", "o/r")
      .env("GITHUB_STEP_SUMMARY", "summary")
      .env("GITHUB_EVENT_NAME", name)
      .env("GITHUB_EVENT_PATH", "event")
      .stdout(fs::File::create(self.0.join("stdout")).unwrap())
      .stderr(fs::File::create(self.0.join("stderr")).unwrap());
    process
  }

  fn sweep(&self) -> bool {
    self.trigger("workflow_run", json!({"action":"completed"}))
  }

  fn ci_sweep(&self) -> bool {
    self.exit_code_of("ci-success", "workflow_run", json!({"action":"completed"})) == 0
  }

  fn merge_group(&self, event: Value) -> bool {
    self.exit_code_of("merge-group", "merge_group", event) == 0
  }
}

fn merge_group_event(head_ref: &str) -> Value {
  json!({
    "merge_group": {
      "head_sha": sha(777),
      "base_sha": sha(999),
      "head_ref": head_ref,
    }
  })
}

#[test]
fn merge_group_publishes_pr_readiness_on_the_group_head() {
  let event = merge_group_event(&format!("refs/heads/gh-readonly-queue/main/pr-1-{}", "b".repeat(40)));
  for blocked in [false, true] {
    let r = Run::new(1);
    let mut g = graph(1);
    if blocked {
      block(&mut g, 1);
    }
    r.set("graph-default", g);
    assert!(r.merge_group(event.clone()));
    let log = r.log("post");
    let state = if blocked { "failure" } else { "success" };
    assert!(
      log.contains(&format!("/statuses/{} -f context=PR readiness -f state={state}", sha(777))),
      "{blocked}: {log}"
    );
    assert!(!log.contains(&sha(1)), "merge group publishes only on its head: {log}");
    assert!(r.log("list").is_empty(), "merge group reads the PR by number, not every open PR");
  }
}

#[test]
fn merge_group_rejects_other_events_and_refs_and_reports_unavailable_evidence() {
  let r = Run::new(1);
  assert_eq!(r.exit_code_of("merge-group", "workflow_run", json!({})), 1);
  assert!(r.log("post").is_empty());
  for head_ref in [
    "",
    "refs/heads/feature/pr-1-aaaa",
    "refs/heads/gh-readonly-queue/main/pr-x-aaaa",
    "refs/heads/gh-readonly-queue/main/pr-1-",
  ] {
    assert!(!r.merge_group(merge_group_event(head_ref)), "{head_ref:?}");
    assert!(r.log("post").is_empty(), "{head_ref:?}");
  }
  let r = Run::new(1);
  r.set("graph-default", json!({"errors":[{"message":"partial response"}]}));
  assert!(!r.merge_group(merge_group_event(&format!("refs/heads/gh-readonly-queue/main/pr-1-{}", "b".repeat(40)))));
  let log = r.log("post");
  assert!(
    log.contains(&format!("/statuses/{} -f context=PR readiness -f state=error", sha(777))),
    "unreadable evidence fails the merge group instead of waiting: {log}"
  );
}

#[test]
fn merge_group_never_leaves_pending_on_the_group_head() {
  let event = merge_group_event(&format!("refs/heads/gh-readonly-queue/main/pr-1-{}", "b".repeat(40)));
  let mut incomplete = graph(1);
  pr(&mut incomplete, 1)["baseRef"]["target"]["oid"] = json!(sha(888));

  let r = Run::new(1);
  r.set("graph0", incomplete.clone());
  assert!(r.merge_group(event.clone()));
  let log = r.log("post");
  assert!(
    log.contains(&format!("/statuses/{} -f context=PR readiness -f state=success", sha(777))) && !log.contains("state=pending"),
    "a transient incomplete PR read is retried until its verdict settles: {log}"
  );

  let r = Run::new(1);
  r.set("graph-default", incomplete);
  assert!(!r.merge_group(event));
  let log = r.log("post");
  assert!(
    log.contains(&format!("/statuses/{} -f context=PR readiness -f state=error", sha(777))) && !log.contains("state=pending"),
    "no later run refreshes the group head, so a verdict still pending fails the merge group: {log}"
  );
  assert_eq!(r.log("graph").lines().count(), 4, "the run reads the queued PR at most 4 times");
}

#[test]
fn merge_group_allows_unknown_mergeable_without_weakening_pr_head_or_blockers() {
  let event = merge_group_event(&format!("refs/heads/gh-readonly-queue/main/pr-1-{}", "b".repeat(40)));

  // merge-group with stale mergeable=UNKNOWN and 0 open threads succeeds immediately on read 1.
  let r = Run::new(1);
  let mut unknown_clear = graph(1);
  pr(&mut unknown_clear, 1)["mergeable"] = json!("UNKNOWN");
  r.set("graph-default", unknown_clear.clone());
  assert!(r.merge_group(event.clone()));
  let log = r.log("post");
  assert!(
    log.contains(&format!(
      "/statuses/{} -f context=PR readiness -f state=success -f description=#1 Merge queue head built, 0 unresolved review threads",
      sha(777)
    )),
    "merge-group must succeed on stale UNKNOWN mergeable: {log}"
  );
  assert_eq!(r.log("graph").lines().count(), 1, "UNKNOWN mergeable on merge-group needs no re-read");

  // merge-group with mergeable=UNKNOWN and an unresolved review thread still fails immediately.
  let r = Run::new(1);
  let mut unknown_blocked = unknown_clear.clone();
  block(&mut unknown_blocked, 1);
  r.set("graph-default", unknown_blocked);
  assert!(r.merge_group(event.clone()));
  let log = r.log("post");
  assert!(
    log.contains(&format!("/statuses/{} -f context=PR readiness -f state=failure", sha(777))),
    "unresolved review threads must still block merge-group with UNKNOWN mergeable: {log}"
  );

  // merge-group with explicit CONFLICTING still fails immediately.
  let r = Run::new(1);
  let mut conflicting = graph(1);
  pr(&mut conflicting, 1)["mergeable"] = json!("CONFLICTING");
  r.set("graph-default", conflicting);
  assert!(r.merge_group(event));
  let log = r.log("post");
  assert!(
    log.contains(&format!("/statuses/{} -f context=PR readiness -f state=failure", sha(777))),
    "CONFLICTING must still fail merge-group: {log}"
  );

  // reconcile keeps PR head pending on UNKNOWN while publishing success on the merge_group head.
  let r = Run::new(1);
  let mut queued_unknown = unknown_clear;
  with_merge_queue(
    &mut queued_unknown,
    json!([{
      "headCommit": {"oid": sha(777), "status": null},
      "pullRequest": {"number": 1}
    }]),
  );
  r.set("graph-default", queued_unknown);
  assert!(r.sweep());
  let log = r.log("post");
  assert!(
    log.contains(&format!("/statuses/{} -f context=PR readiness -f state=pending", sha(1))),
    "PR head must stay pending on UNKNOWN mergeable: {log}"
  );
  assert!(
    log.contains(&format!("/statuses/{} -f context=PR readiness -f state=success", sha(777))),
    "merge_group head must succeed on stale UNKNOWN mergeable: {log}"
  );
}

#[test]
fn merge_group_error_verdict_fails_the_run() {
  let event = merge_group_event(&format!("refs/heads/gh-readonly-queue/main/pr-1-{}", "b".repeat(40)));
  let mut unknown = graph(1);
  pr(&mut unknown, 1)["mergeable"] = json!("BOGUS");
  let r = Run::new(1);
  r.set("graph-default", unknown);
  assert!(!r.merge_group(event), "an error verdict on the group head never exits successfully");
  let log = r.log("post");
  assert!(
    log.contains(&format!("/statuses/{} -f context=PR readiness -f state=error", sha(777))),
    "the error verdict is still published on the group head: {log}"
  );
  assert_eq!(r.log("graph").lines().count(), 1, "an error verdict is not read again");
}

fn with_merge_queue(body: &mut Value, entries: Value) {
  let count = entries.as_array().map_or(0, Vec::len);
  body["data"]["repository"]["mergeQueue"] = json!({"entries": {"totalCount": count, "nodes": entries}});
}

#[test]
fn reconcile_refreshes_merge_group_head_on_review_or_conflict() {
  let group_head = sha(777);
  let queued = |state: &str, desc: &str| {
    json!([{
      "headCommit": {
        "oid": group_head,
        "status": {
          "contexts": [{"context": "PR readiness", "state": state, "description": desc}]
        }
      },
      "pullRequest": {"number": 1}
    }])
  };

  // New unresolved review thread turns a green group head to failure.
  let r = Run::new(1);
  let mut body = graph(1);
  block(&mut body, 1);
  with_merge_queue(&mut body, queued("SUCCESS", "#1 No conflict, 0 unresolved review threads"));
  r.set("graph-default", body);
  assert!(r.sweep());
  let log = r.log("post");
  assert!(
    log.contains(&format!("/statuses/{group_head} -f context=PR readiness -f state=failure")),
    "review thread opened while queued must turn group head to failure: {log}"
  );

  // Merge conflict turns a green group head to failure.
  let r = Run::new(1);
  let mut body = graph(1);
  pr(&mut body, 1)["mergeable"] = json!("CONFLICTING");
  with_merge_queue(&mut body, queued("SUCCESS", "#1 No conflict, 0 unresolved review threads"));
  r.set("graph-default", body);
  assert!(r.trigger("push", json!({})));
  let log = r.log("post");
  assert!(
    log.contains(&format!("/statuses/{group_head} -f context=PR readiness -f state=failure")),
    "conflict while queued must turn group head to failure: {log}"
  );

  // Resolving the review thread restores success on the group head.
  let r = Run::new(1);
  let mut body = graph(1);
  with_merge_queue(&mut body, queued("FAILURE", "#1 No conflict, 1 unresolved review thread"));
  r.set("graph-default", body);
  assert!(r.sweep());
  let log = r.log("post");
  assert!(
    log.contains(&format!("/statuses/{group_head} -f context=PR readiness -f state=success")),
    "resolved review thread must restore group head to success: {log}"
  );

  // Matching group head status emits no redundant write.
  let r = Run::new(1);
  let mut body = graph(1);
  with_merge_queue(&mut body, queued("SUCCESS", "#1 No conflict, 0 unresolved review threads"));
  r.set("graph-default", body);
  assert!(r.sweep());
  assert!(r.log("post").is_empty(), "matching group head status must not write again: {}", r.log("post"));
}

#[test]
fn reconcile_handles_pending_head_commit_and_truncated_merge_queue() {
  // Entry without a created headCommit yet is skipped cleanly.
  let r = Run::new(1);
  let mut body = graph(1);
  with_merge_queue(&mut body, json!([{"headCommit": null, "pullRequest": {"number": 1}}]));
  r.set("graph-default", body);
  assert!(r.sweep());
  assert!(r.log("post").is_empty());

  // Truncated mergeQueue entries fail closed.
  let r = Run::new(1);
  let mut body = graph(1);
  body["data"]["repository"]["mergeQueue"] = json!({"entries": {"totalCount": 101, "nodes": []}});
  r.set("graph-default", body);
  assert!(!r.sweep(), "truncated merge queue entries must fail closed");
}

#[test]
fn reconcile_refreshes_merge_group_when_first_batch_fails() {
  let group_head = sha(777);
  let queued = |number: u64| {
    json!([{
      "headCommit": {
        "oid": group_head,
        "status": {
          "contexts": [{
            "context": "PR readiness",
            "state": "SUCCESS",
            "description": format!("#{number} No conflict, 0 unresolved review threads")
          }]
        }
      },
      "pullRequest": {"number": number}
    }])
  };

  // Multi-batch: batch 0 fails, batch 1 carries mergeQueue for queued PR #21.
  let r = Run::new(21);
  let mut body = graph(21);
  block(&mut body, 21);
  with_merge_queue(&mut body, queued(21));
  r.set("graph0", json!({"errors": [{"message": "batch 0 transient failure"}]}));
  r.set("graph-default", body);
  assert!(r.sweep());
  let log = r.log("post");
  assert!(
    log.contains(&format!("/statuses/{group_head} -f context=PR readiness -f state=failure")),
    "later batch must load mergeQueue after batch 0 failure: {log}"
  );

  // Single-batch: batch 0 fails, standalone mergeQueue fallback still sees the queued group head.
  let r = Run::new(1);
  let mut blocked = graph(1);
  block(&mut blocked, 1);
  with_merge_queue(&mut blocked, queued(1));
  let mut queue_only = json!({"data": {"repository": {}}});
  with_merge_queue(&mut queue_only, queued(1));
  r.set("graph0", json!({"errors": [{"message": "batch 0 transient failure"}]}));
  r.set("graph1", queue_only);
  r.set("graph-default", blocked);
  assert!(r.sweep());
  let log = r.log("post");
  assert!(
    log.contains(&format!("/statuses/{group_head} -f context=PR readiness -f state=failure")),
    "standalone mergeQueue fallback must prevent stale success on group head: {log}"
  );
}

#[test]
fn merge_group_does_not_overwrite_newer_refresh_with_stale_success() {
  let event = merge_group_event(&format!("refs/heads/gh-readonly-queue/main/pr-1-{}", "b".repeat(40)));
  let prior_failure = json!([{
    "context": "PR readiness",
    "state": "failure",
    "description": "#1 No conflict, 1 unresolved review thread"
  }]);

  // Earlier read saw clear, reconcile wrote failure before publish; merge-group must re-read and publish failure.
  let r = Run::new(1);
  let clear = graph(1);
  let mut blocked = graph(1);
  block(&mut blocked, 1);
  r.set("graph0", clear.clone());
  r.set("graph-default", blocked);
  r.set("prior1", prior_failure.clone());
  assert!(r.merge_group(event.clone()));
  let log = r.log("post");
  assert!(
    log.contains(&format!("/statuses/{} -f context=PR readiness -f state=failure", sha(777))) && !log.contains("state=success"),
    "merge-group must not overwrite newer failure with stale success: {log}"
  );

  // Unverifiable prior status fails closed instead of publishing success.
  let r = Run::new(1);
  r.set("graph-default", clear.clone());
  r.fail("prior1");
  assert!(!r.merge_group(event.clone()));
  let log = r.log("post");
  assert!(
    log.contains(&format!("/statuses/{} -f context=PR readiness -f state=error", sha(777))) && !log.contains("state=success"),
    "unverifiable prior status must fail closed: {log}"
  );

  // Incomplete evidence on confirmation re-read publishes error and fails (never pending or stale success).
  let r = Run::new(1);
  let mut incomplete = graph(1);
  pr(&mut incomplete, 1)["baseRef"]["target"]["oid"] = json!(sha(888));
  r.set("graph0", clear);
  r.set("graph-default", incomplete);
  r.set("prior1", prior_failure);
  assert!(!r.merge_group(event));
  let log = r.log("post");
  assert!(
    log.contains(&format!("/statuses/{} -f context=PR readiness -f state=error", sha(777))) && !log.contains("state=success") && !log.contains("state=pending"),
    "incomplete evidence after newer failure must publish error: {log}"
  );
}

#[test]
fn merge_group_contract_covers_required_check() {
  let writer = include_str!("../../../../.github/workflows/pr-readiness.yml");
  let workflow: Value = pr_signal_yaml::parse(writer.as_bytes()).unwrap();
  assert_eq!(workflow["on"]["merge_group"]["types"], json!(["checks_requested"]));
  assert_eq!(workflow["jobs"]["reconcile"]["if"], json!("${{ github.event_name != 'merge_group' }}"));
  let job = &workflow["jobs"]["merge-group"];
  assert_eq!(job["if"], json!("${{ github.event_name == 'merge_group' }}"));
  assert_eq!(job["needs"], json!("trusted-build"));
  assert_eq!(job["permissions"]["statuses"], json!("write"));
  assert_eq!(
    job["env"]["BINARY"],
    json!("pr-readiness-${{ github.run_id }}-${{ needs.trusted-build.outputs.attempt }}-${{ needs.trusted-build.outputs.main }}")
  );
  let merge_group_job = &writer[writer.find("\n  merge-group:\n").expect("merge-group job")..];
  let verify = merge_group_job.find("sha256sum --check").expect("merge-group verifies the binary digest");
  let run = merge_group_job.find("\"./$BINARY\" merge-group").expect("merge-group runs the verified binary");
  assert!(verify < run, "merge-group runs the binary only after verifying its digest");
}
#[test]
fn closure_hides_blocker() {
  for conflict in [true, false] {
    let r = Run::new(102);
    let mut g = graph(102);
    if conflict {
      pr(&mut g, 101)["mergeable"] = json!("CONFLICTING")
    } else {
      block(&mut g, 101)
    }
    r.set("graph-default", g);
    let mut first = list(102);
    first[1].as_array_mut().unwrap().remove(0);
    r.set("list0", first);
    let mut stable = list(102);
    stable[0].as_array_mut().unwrap().remove(0);
    r.set("list-default", stable);
    assert!(r.sweep());
    let log = r.log("post");
    assert_eq!(log.lines().count(), 1);
    assert!(log.contains(&sha(101)) && log.contains("state=failure"));
  }
}
#[test]
fn shared_prewrite() {
  let r = Run::new(102);
  let mut full = list(102);
  full[1][0]["head"]["sha"] = json!(sha(100));
  let mut g = graph(102);
  block(&mut g, 101);
  let p = pr(&mut g, 101);
  p["headRefOid"] = json!(sha(100));
  p["commits"]["nodes"][0]["commit"]["oid"] = json!(sha(100));
  for n in [100, 101] {
    pr(&mut g, n)["commits"]["nodes"][0]["commit"]["status"]["contexts"][0] = json!({"context":"PR readiness","state":"FAILURE","description":"#101 No conflict, 1 unresolved review thread | #100 No conflict, 0 unresolved review threads"})
  }
  pr(&mut g, 2)["commits"]["nodes"][0]["commit"]["status"] = Value::Null;
  r.set("graph-default", g);
  r.set("list0", full.clone());
  r.set("list1", full.clone());
  let mut partial = full.clone();
  partial[1].as_array_mut().unwrap().remove(0);
  r.set("list2", partial);
  full[0].as_array_mut().unwrap().remove(0);
  r.set("list-default", full);
  assert!(r.sweep());
  assert!(r.log("post").contains(&sha(2)));
  assert!(!r.log("post").lines().any(|s| s.contains(&sha(100)) && s.contains("state=success")));
}
#[test]
fn equal_count() {
  for replacement in [true, false] {
    let r = Run::new(102);
    let mut first = list(102);
    if replacement {
      first[0][0]["number"] = json!(103)
    } else {
      first[0][0]["head"]["sha"] = json!(sha(103))
    }
    r.set("list0", first);
    assert!(r.sweep());
    assert_eq!(r.log("list").lines().count(), 3);
    assert!(r.log("post").is_empty())
  }
}
#[test]
fn boundary() {
  for (n, k) in [(0, 1), (99, 1), (100, 2), (101, 2)] {
    let r = Run::new(n);
    assert!(r.sweep());
    assert_eq!(r.log("list").lines().count(), k);
    assert!(r.log("post").is_empty())
  }
}
#[test]
fn unavailable_or_duplicate() {
  for duplicate in [false, true] {
    let r = Run::new(101);
    if duplicate {
      let mut l = list(101);
      l[1][0]["number"] = json!(1);
      r.set("list1", l)
    } else {
      r.fail("list1")
    }
    assert!(!r.sweep());
    assert!(r.log("post").is_empty());
    assert_eq!(r.log("list").lines().count(), 2)
  }
}
#[test]
fn instability() {
  let r = Run::new(101);
  let mut l = list(101);
  l[0][0]["head"]["sha"] = json!(sha(999));
  r.set("list1", l);
  assert!(!r.sweep());
  assert_eq!(r.log("list").lines().count(), 3);
  assert!(r.log("post").is_empty());
  let mut g = graph(101);
  pr(&mut g, 1)["commits"]["nodes"][0]["commit"]["status"] = Value::Null;
  r.set("graph-default", g);
  assert!(r.sweep());
  assert!(r.log("post").contains("state=success"))
}
#[test]
fn base_edit() {
  for (old, new, state) in
    [("dev", "main", "failure"), ("main", "dev", "success"), ("dev", "other", ""), ("", "main", "")]
  {
    let r = Run::new(1);
    let mut g = graph(1);
    if new == "main" {
      block(&mut g, 1)
    } else {
      pr(&mut g, 1)["commits"]["nodes"][0]["commit"]["status"]["contexts"][0]["state"] = json!("FAILURE")
    }
    r.set("graph-default", g);
    let changes = if old.is_empty() { json!({"body":{"from":"text"}}) } else { json!({"base":{"ref":{"from":old}}}) };
    assert!(r.run(json!({"action":"edited","changes":changes,"pull_request":{"base":{"ref":new}}})));
    if state.is_empty() {
      assert!(r.log("list").is_empty())
    } else {
      assert!(r.log("post").contains(&format!("state={state}")))
    }
  }
}
fn paged(r: &Run, open: bool) {
  let mut first = graph(1);
  let mut last = graph(1);
  pr(&mut first, 1)["reviewThreads"] = json!({"totalCount":101,"nodes":(1..=100).map(|i|json!({"id":i.to_string(),"isResolved":true})).collect::<Vec<_>>(),"pageInfo":{"hasNextPage":true,"endCursor":"x"}});
  pr(&mut last, 1)["reviewThreads"] =
    json!({"totalCount":101,"nodes":[{"id":"101","isResolved":!open}],"pageInfo":{"hasNextPage":false}});
  for i in 0..12 {
    r.set(&format!("graph{i}"), if i % 2 == 0 { first.clone() } else { last.clone() })
  }
}
#[test]
fn repeated_cross_page_swap() {
  for open in [false, true] {
    let r = Run::new(1);
    paged(&r, open);
    assert!(r.sweep());
    assert!(r.log("post").contains(if open { "state=failure" } else { "state=pending" }));
    assert!(!r.log("post").contains("state=success"))
  }
}
#[test]
fn post_write_loss() {
  for failed in [false, true] {
    let r = Run::new(3);
    let mut g = graph(3);
    for n in 1..=3 {
      pr(&mut g, n)["commits"]["nodes"][0]["commit"]["status"] = Value::Null
    }
    block(&mut g, 3);
    r.set("graph-default", g);
    r.fail("list2");
    if failed {
      r.fail("post3")
    }
    assert!(!r.sweep());
    let log = r.log("post");
    let posts: Vec<_> = log.lines().collect();
    assert_eq!(posts.len(), 5);
    for n in 1..=2 {
      assert!(posts[n - 1].contains("state=success"));
      assert!(posts[n + 2].contains("state=pending") && posts[n + 2].contains(&sha(n)))
    }
    assert!(posts[2].contains("state=failure"));
    assert!(r.sweep());
    assert!(r.log("post").lines().skip(5).any(|s| s.contains("state=success")));
  }
}

fn assert_ready_guard(yaml: &str) {
  let workflow: Value = pr_signal_yaml::parse(yaml.as_bytes()).unwrap();
  let job = &workflow["jobs"]["readiness-tests"];
  assert_eq!(job["if"], READY_IF);
  assert!(job["steps"].as_array().unwrap().iter().all(|step| step.get("if").is_none()));
  assert!(!yaml.contains("paths"));
}

#[test]
fn selection() {
  let workflow = include_str!("../../../../.github/workflows/pr-readiness.yml");
  assert!(!workflow.contains("pr_readiness.py"));
  assert!(!workflow.contains("edited"));
  assert!(workflow.contains(r#"cron: "*/5 * * * *""#));
  assert!(!workflow.contains("actions/checkout"));
  let checks = fs::read_to_string("../../../.github/workflows/pr-readiness-tests.yml").unwrap();
  assert_ready_guard(&checks);
  assert!(
    checks.contains("pull_request:")
      && checks.contains("cargo test --locked --manifest-path tools/xtask/Cargo.toml -p xtask --test pr_readiness")
  );
  for name in ["pr_readiness.py", "pr_readiness_test.py"] {
    assert!(!std::path::Path::new("../../../scripts").join(name).exists())
  }
}
#[path = "pr_readiness/ci_success.rs"]
mod ci_success;
#[path = "pr_readiness/protection_pin.rs"]
mod protection_pin;
#[path = "pr_readiness/publisher_queue.rs"]
mod publisher_queue;
mod replay {
  use quint_connect::runner::{run_test, Config as ReplayConfig, RunConfig};
  use std::{cell::Cell, collections::BTreeSet, fs, rc::Rc, thread};

  use quint_connect::*;

  use crate::{graph, paged, pr, Run, Value};
  #[derive(Default, Clone, Debug, Eq, PartialEq, serde::Deserialize)]
  struct StateView {
    phase: usize,
    opened: BTreeSet<usize>,
    seen: BTreeSet<usize>,
    status: String,
  }
  #[derive(Default)]
  struct Cli {
    state: StateView,
    mutant: Option<(usize, &'static str)>,
    observed_phase: Rc<Cell<usize>>,
  }
  fn mutate_write(run: &Run, index: usize, replacement: Option<&str>) {
    if let Some(state) = replacement {
      fs::write(run.0.join(format!("mutate{index}")), state).unwrap();
    }
  }

  fn published(r: &Run, replacement: Option<&str>, expected_ok: bool) -> String {
    mutate_write(r, 0, replacement);
    assert_eq!(r.sweep(), expected_ok);
    let log = r.log("accepted");
    assert_eq!(log.lines().count(), 1);
    assert!(log.contains(&format!("/statuses/{} -f context=PR readiness", super::sha(1))));
    log.split_whitespace().find_map(|s| s.strip_prefix("state=")).expect("expected a status write").to_owned()
  }
  fn single_page(merge: &str, blocked: bool, replacement: Option<&str>) -> String {
    let r = Run::new(1);
    let mut g = graph(1);
    pr(&mut g, 1)["commits"]["nodes"][0]["commit"]["status"] = Value::Null;
    pr(&mut g, 1)["mergeable"] = Value::from(merge);
    if blocked {
      super::block(&mut g, 1);
    }
    r.set("graph-default", g);
    published(&r, replacement, true)
  }
  fn interrupted(message: &str, replacement: Option<&str>) -> String {
    let run = Run::new(1);
    fs::write(run.0.join("graph-default"), format!("stderr:gh: {message}")).unwrap();
    published(&run, replacement, !message.starts_with("Resource not accessible"))
  }

  fn partial_response(replacement: Option<&str>) -> String {
    let run = Run::new(1);
    let mut body = graph(1);
    pr(&mut body, 1)["commits"]["nodes"][0]["commit"]["status"] = Value::Null;
    body["errors"] = serde_json::json!([{"message":"upstream unavailable"}]);
    run.set("graph-default", body);
    published(&run, replacement, true)
  }

  fn last_round(replacement: Option<&str>) -> String {
    let run = Run::new(1);
    let mut clear = graph(1);
    pr(&mut clear, 1)["commits"]["nodes"][0]["commit"]["status"] = Value::Null;
    let mut bad = clear.clone();
    super::block(&mut bad, 1);
    for (index, response) in [bad.clone(), bad.clone(), clear.clone(), bad, clear].into_iter().enumerate() {
      run.set(&format!("graph{index}"), response);
    }
    mutate_write(&run, 3, replacement);
    assert!(run.sweep());
    let accepted = run.log("accepted");
    let writes: Vec<_> = accepted
      .lines()
      .map(|line| line.split_whitespace().find_map(|field| field.strip_prefix("state=")).unwrap())
      .collect();
    assert_eq!(writes.len(), 4);
    assert_eq!(&writes[..3], ["failure", "success", "failure"]);
    writes[3].to_owned()
  }

  fn revisit(previous: &str, phase: usize) -> String {
    let run = Run::new(1);
    if phase == 25 {
      run.set("prior1", serde_json::json!([{"context":"PR readiness","state":previous,"description":"prior"}]));
      fs::write(run.0.join("graph-default"), "stderr:gh: HTTP 429").unwrap();
    } else {
      let mut body = graph(1);
      let node = pr(&mut body, 1);
      let context = &mut node["commits"]["nodes"][0]["commit"]["status"]["contexts"][0];
      context["state"] = previous.to_uppercase().into();
      context["description"] = "prior".into();
      if phase == 24 {
        node["mergeable"] = "UNKNOWN".into();
      } else if phase == 26 {
        super::block(&mut body, 1);
      }
      run.set("graph-default", body);
    }
    assert!(run.sweep());
    let accepted = run.log("accepted");
    if accepted.is_empty() {
      assert_eq!(previous, "failure");
      assert!(matches!(phase, 24 | 25));
      return previous.to_owned();
    }
    assert_eq!(accepted.lines().count(), 1);
    accepted.split_whitespace().find_map(|field| field.strip_prefix("state=")).unwrap().to_owned()
  }

  impl State<Cli> for StateView {
    fn from_driver(driver: &Cli) -> Result<Self> {
      driver.observed_phase.set(driver.state.phase);
      Ok(driver.state.clone())
    }
  }
  impl Driver for Cli {
    type State = StateView;

    fn step(&mut self, step: &Step) -> Result {
      let s = &mut self.state;
      s.phase += 1;
      let replacement = self.mutant.filter(|(phase, _)| *phase == s.phase).map(|(_, state)| state);
      switch!(step{
      init=>*s=StateView{opened:BTreeSet::from([101]),status:"unpublished".into(),..Default::default()},
      front=>s.seen=s.opened.range(..=100).copied().collect(),
      reopenFirst=>{s.opened.insert(1);},
      closeLast=>{s.opened.remove(&101);},
      back=>{s.seen.extend(s.opened.range(101..).copied());},
      reopenLast=>{s.opened.insert(101);},
      closeFirst=>{s.opened.remove(&1);},
      publish=>{
        s.status = if self.mutant == Some((11, "success")) {
          single_page("MERGEABLE", false, None)
        } else {
          let r = Run::new(1);
          paged(&r, s.seen.contains(&101));
          published(&r, None, true)
        };
      },
      recalculate=>{
        s.opened.clear();
        s.seen.clear();
        s.status = single_page("UNKNOWN", false, replacement);
      },
      review=>{
        s.opened.insert(1);
        s.seen.insert(1);
        s.status = single_page("UNKNOWN", true, None);
      },
      recoverSinglePage=>{
        s.opened.clear();
        s.seen.clear();
        s.status = single_page("MERGEABLE", false, None);
      },
      partial=>s.status = partial_response(replacement),
      throttled=>s.status = interrupted("Too Many Requests (HTTP 429)", replacement),
      serverFailure=>s.status = interrupted("Service Unavailable (HTTP 503)", replacement),
      secondary=>s.status = interrupted("secondary rate limit (HTTP 403)", replacement),
      disconnected=>s.status = interrupted("connection reset by peer", replacement),
      timeout=>s.status = interrupted("i/o timeout", replacement),
      fourthChange=>s.status = last_round(replacement),
      forbidden=>s.status = interrupted("Resource not accessible by integration (HTTP 403)", replacement),
      recovered=>s.status = single_page("MERGEABLE", false, None),
      retryUnknown=>{ s.phase=24; s.status=revisit(&s.status,24); },
      retryLimited=>{ s.phase=25; s.status=revisit(&s.status,25); },
      newBlocker=>{
        s.phase=26;
        s.opened.insert(1);
        s.seen.insert(1);
        s.status=revisit(&s.status,26);
      },
      resolve=>{
        s.phase=27;
        s.opened.clear();
        s.seen.clear();
        s.status=revisit(&s.status,27);
      }
      })
    }
  }
  #[quint_run(spec = "../specs/pr_readiness.qnt", max_samples = 1, max_steps = 31)]
  fn alternating() -> impl Driver {
    Cli::default()
  }
  #[test]
  fn detects_truncated_evidence() {
    reject_mutant(11, "success", "truncated");
  }
  #[test]
  fn rejects_faulty_publications() {
    thread::scope(|scope| {
      for (phase, replacement, name) in [
        (12, "error", "unknown"),
        (15, "success", "partial"),
        (16, "error", "429"),
        (17, "error", "503"),
        (18, "error", "secondary"),
        (21, "error", "fourth"),
        (22, "pending", "permission"),
      ] {
        scope.spawn(move || reject_mutant(phase, replacement, name));
      }
    });
  }

  fn reject_mutant(phase: usize, replacement: &'static str, name: &str) {
    let driver = Cli { mutant: Some((phase, replacement)), ..Default::default() };
    let observed = Rc::clone(&driver.observed_phase);
    let config = ReplayConfig {
      test_name: name.into(),
      gen_config: RunConfig {
        spec: "../specs/pr_readiness.qnt".into(),
        main: None,
        init: None,
        step: None,
        max_samples: Some(1),
        max_steps: Some(phase),
        seed: "0x923".into(),
      },
    };
    let err = run_test(driver, config).expect_err("mutant survived");
    assert!(err.to_string().contains("State invariant failed"), "{name}: {err:#}");
    assert_eq!(observed.get(), phase, "unexpected divergence for {name}");
  }
}
#[test]
fn recalculating() {
  for (merge, blocked, incomplete, expected) in
    [("UNKNOWN", false, true, "error"), ("INVALID", true, false, "error"), ("UNKNOWN", false, false, "pending")]
  {
    let r = Run::new(1);
    let mut g = graph(1);
    pr(&mut g, 1)["mergeable"] = json!(merge);
    if blocked {
      block(&mut g, 1);
    }
    if incomplete {
      pr(&mut g, 1)["reviewThreads"]["totalCount"] = json!(1);
    }
    r.set("graph-default", g);
    assert!(r.sweep());
    let post = r.log("accepted");
    assert_eq!(r.log("summary").contains("GitHub is recalculating"), expected == "pending");
    assert_eq!(post.lines().count(), 1);
    assert!(post.contains(&format!("state={expected}")), "{post}");
  }
}

#[test]
fn recalculating_with_blocker() {
  let r = Run::new(1);
  let mut g = graph(1);
  block(&mut g, 1);
  pr(&mut g, 1)["mergeable"] = json!("UNKNOWN");
  r.set("graph-default", g);
  assert!(r.sweep());
  assert!(r.log("accepted").contains("state=failure"));
}

#[test]
fn recalculating_replaces_acknowledged_success() {
  let r = Run::new(1);
  let mut g = graph(1);
  pr(&mut g, 1)["commits"]["nodes"][0]["commit"]["status"] = Value::Null;
  r.set("graph0", g.clone());
  r.set("graph1", g.clone());
  pr(&mut g, 1)["mergeable"] = json!("UNKNOWN");
  r.set("graph-default", g);
  assert!(r.sweep());
  let posts = r.log("accepted");
  let states = posts.split_whitespace().filter_map(|s| s.strip_prefix("state=")).collect::<Vec<_>>();
  assert_eq!(states, ["success", "pending"]);
}

#[test]
fn recalculating_shared_head() {
  use pr_readiness_domain::*;
  let states = ["error", "failure", "pending", "success"];
  for (i, a) in states.iter().enumerate() {
    for (k, b) in states.iter().enumerate() {
      let row = |number, state| Row {
        number,
        base: sha(9),
        status: Status(state, "detail".into()),
        previous: None,
        cleared: false,
      };
      assert_eq!(aggregate(&[row(1, a), row(2, b)], |_| unreachable!()).0, states[i.min(k)]);
    }
  }
}

#[test]
fn recalculating_correction() {
  use pr_readiness_domain::*;
  let mut threads = Threads::default();
  threads.page(0, vec![], false, None).unwrap();
  let pending = threads.verdict("UNKNOWN");
  let success = threads.verdict("MERGEABLE");
  let mut journal = Journal::default();
  journal.record("h", success.clone(), true, false);
  journal.record("p", pending.clone(), true, false);
  assert_eq!(compensate(&journal.acknowledged), Written::from([("h".into(), unknown())]));
  journal.record("h", pending.clone(), false, false);
  let row = |status| Row { number: 1, base: sha(9), status, previous: None, cleared: false };
  assert_eq!(journal.correction("h", Some(&[row(success)]), |_| unreachable!()), Some(unknown()));
  let correction = journal.correction("h", Some(&[row(pending)]), |_| unreachable!()).unwrap();
  assert_eq!(correction.0, "pending");
  journal.record("h", correction, true, true);
  assert!(journal.needs_repair() && journal.outstanding() == 0);
  assert!(!journal.needs_correction("h"));
}

/// A recovery pending whose write response was lost replaces the published failure when the
/// reread cannot confirm it but every row's review read is clear, and keeps it otherwise (#1269).
#[test]
fn lost_recovery_write_does_not_restore_failure() {
  use pr_readiness_domain::*;
  let failure = Status("failure", "#1 Main PR CI cancelled".into());
  let pending = Status("pending", "#1 Main PR CI running".into());
  for cleared in [false, true] {
    let mut journal = Journal::default();
    journal.record("h", failure.clone(), true, false);
    journal.record("h", pending.clone(), false, false);
    let row =
      Row { number: 1, base: sha(9), status: Status("pending", "Main PR CI running".into()), previous: None, cleared };
    let correction = journal.correction("h", Some(&[row]), |_| unreachable!());
    assert_eq!(correction, Some(if cleared { pending.clone() } else { failure.clone() }), "cleared={cleared}");
  }
}

#[test]
fn malformed_or_stale() {
  for scenario in 0..8 {
    let r = Run::new(1);
    let mut g = graph(1);
    match scenario {
      | 0 => pr(&mut g, 1)["headRefOid"] = json!(sha(10)),
      | 1 => pr(&mut g, 1)["baseRef"]["target"]["oid"] = json!(sha(10)),
      | 2 => pr(&mut g, 1)["commits"]["nodes"][0]["commit"]["oid"] = json!(sha(10)),
      | 3 => pr(&mut g, 1)["reviewThreads"]["totalCount"] = json!(1),
      | 4 => pr(&mut g, 1)["mergeable"] = json!("INVALID"),
      | 5 => g["errors"] = json!([{"message":"partial"}]),
      | 6 => {
        pr(&mut g, 1)["reviewThreads"] = json!({"totalCount":2,"nodes":[{"id":"x","isResolved":true},{"id":"x","isResolved":true}],"pageInfo":{"hasNextPage":false}})
      },
      | _ => pr(&mut g, 1)["reviewThreads"]["nodes"] = Value::Null,
    }
    r.set("graph-default", g);
    assert!(r.sweep());
    let log = r.log("post");
    assert!(log.contains(if matches!(scenario, 0..=2 | 5) { "state=pending" } else { "state=error" }));
    assert!(!log.contains("state=success"));
  }
}
#[test]
fn existing_checks_and_shared_recovery() {
  for blocked in [1, 2] {
    let r = Run::new(2);
    let mut g = graph(2);
    let mut l = list(2);
    l[0][1]["head"]["sha"] = json!(sha(1));
    r.set("list-default", l);
    pr(&mut g, 2)["headRefOid"] = json!(sha(1));
    pr(&mut g, 2)["commits"]["nodes"][0]["commit"]["oid"] = json!(sha(1));
    for n in 1..=2 {
      pr(&mut g, n)["commits"]["nodes"][0]["commit"]["status"]["contexts"] =
        json!((0..100).map(|i| json!({"context":format!("ci-{i}"),"state":"SUCCESS"})).collect::<Vec<_>>());
    }
    let mut bad = g.clone();
    block(&mut bad, blocked);
    r.set("graph0", bad.clone());
    r.set("graph1", bad.clone());
    r.set("graph2", g);
    r.set("graph-default", bad);
    assert!(r.sweep());
    let log = r.log("post");
    let posts = log.lines().collect::<Vec<_>>();
    assert_eq!(posts.len(), 3);
    for (line, state) in posts.iter().zip(["failure", "success", "failure"]) {
      assert!(
        line.contains(&format!("state={state}")) && line.contains("context=PR readiness") && line.contains(&sha(1))
      )
    }
  }
}
#[test]
fn stable_retarget_after_close_or_move() {
  for move_head in [true, false] {
    let r = Run::new(2);
    let mut g = graph(2);
    pr(&mut g, 1)["commits"]["nodes"][0]["commit"]["status"]["contexts"][0]["state"] = json!("FAILURE");
    if !move_head {
      r.set("list-default", list(1))
    } else {
      block(&mut g, 2)
    }
    r.set("graph-default", g);
    assert!(r.sweep());
    let log = r.log("post");
    assert!(log.lines().any(|v| v.contains(&sha(1)) && v.contains("state=success")));
    assert_eq!(log.contains("state=failure"), move_head);
  }
}
#[test]
fn conflict_and_main_only_recovery() {
  let r = Run::new(0);
  let head = "f87c121561b87492132030851cdc66a0dff34c8c";
  r.set("list-default", json!([[{"number":685,"head":{"sha":head}}]]));
  let mut g = graph(1);
  let mut p = pr(&mut g, 1).take();
  p["number"] = json!(685);
  p["headRefOid"] = json!(head);
  p["baseRefOid"] = json!(sha(55));
  p["commits"]["nodes"][0]["commit"]["oid"] = json!(head);
  p["commits"]["nodes"][0]["commit"]["status"] = Value::Null;
  g["data"]["repository"]["p685"] = p;
  let mut bad = g.clone();
  let b = pr(&mut bad, 685);
  b["mergeable"] = json!("CONFLICTING");
  b["reviewThreads"] = json!({"totalCount":2,"nodes":[{"id":"PRRT_kwDOWRz3Dc7Ewb95","isResolved":false},{"id":"PRRT_kwDOWRz3Dc7Ewb97","isResolved":false}],"pageInfo":{"hasNextPage":false}});
  r.set("graph0", bad.clone());
  r.set("graph1", bad);
  g["data"]["repository"]["main"]["target"]["oid"] = json!(sha(77));
  pr(&mut g, 685)["baseRef"]["target"]["oid"] = json!(sha(77));
  r.set("graph-default", g);
  assert!(r.sweep());
  let log = r.log("post");
  let posts = log.lines().collect::<Vec<_>>();
  assert_eq!(posts.len(), 2);
  assert!(posts[0].contains("#685 Merge conflict, 2 unresolved review threads") && posts[0].contains("state=failure"));
  assert!(posts[1].contains("state=success"));
  assert!(r.log("graph").contains("baseRef{target{oid}}"));
}
#[test]
fn accepted_then_lost() {
  for fault in ["block", "listing", "correction", "stable"] {
    let r = Run::new(1);
    let mut g = graph(1);
    pr(&mut g, 1)["commits"]["nodes"][0]["commit"]["status"] = Value::Null;
    r.set("graph0", g.clone());
    r.set("graph1", g.clone());
    fs::write(r.0.join("post0"), "lost").unwrap();
    if fault == "listing" {
      r.fail("list2")
    }
    if fault == "correction" {
      r.fail("post1")
    }
    let mut reopened = graph(1);
    if fault != "stable" {
      block(&mut reopened, 1)
    }
    r.set("graph-default", reopened);
    assert_eq!(r.sweep(), fault != "listing");
    assert_eq!(r.log("stdout").contains("::warning::"), matches!(fault, "block" | "correction"));
    let accepted = r.log("accepted");
    let summary = r.log("summary");
    assert!(accepted.lines().next().unwrap().contains("state=success"));
    assert!(r.log("list").lines().count() >= 3);
    assert!(summary.contains("response lost"), "{summary}");
    match fault {
      | "block" => assert!(accepted.ends_with('\n') && accepted.lines().last().unwrap().contains("state=failure")),
      | "listing" => assert!(accepted.lines().last().unwrap().contains("state=pending")),
      | "correction" => assert!(summary.contains("correction unconfirmed") && accepted.lines().count() == 1),
      | _ => assert!(summary.contains("confirmed by reread") && accepted.lines().count() == 1),
    }
    r.set("graph-default", g);
    assert!(r.sweep());
    assert!(r.log("accepted").lines().last().unwrap().contains("state=success"));
  }
}
#[test]
fn final_observation_is_not_publication() {
  let r = Run::new(1);
  let mut clear = graph(1);
  pr(&mut clear, 1)["commits"]["nodes"][0]["commit"]["status"] = Value::Null;
  let mut bad = clear.clone();
  block(&mut bad, 1);
  for i in 0..5 {
    r.set(&format!("graph{i}"), if i == 0 || i % 2 == 1 { bad.clone() } else { clear.clone() });
  }
  assert!(r.sweep());
  let summary = r.log("summary");
  assert!(r.log("post").lines().last().unwrap().contains("state=pending"));
  assert!(summary.contains("observed success") && summary.contains("published pending"), "{summary}");
}
#[test]
fn long_shared_description_changes() {
  let mut results = vec![];
  for blocker in [4, 5] {
    let r = Run::new(6);
    let mut g = graph(6);
    let mut l = list(6);
    for n in 1..=6 {
      l[0][n - 1]["head"]["sha"] = json!(sha(1));
      pr(&mut g, n)["headRefOid"] = json!(sha(1));
      pr(&mut g, n)["commits"]["nodes"][0]["commit"]["oid"] = json!(sha(1));
    }
    block(&mut g, 1);
    block(&mut g, blocker);
    r.set("graph-default", g);
    r.set("list-default", l);
    assert!(r.sweep());
    let post = r.log("post");
    let desc = post.split("description=").nth(1).unwrap().split(" -f").next().unwrap();
    assert!(desc.len() <= 140);
    results.push(desc.to_owned());
  }
  assert_ne!(results[0], results[1]);
}
#[test]
fn correction_rejected_blocks_until_next_sweep() {
  let r = Run::new(1);
  let mut clear = graph(1);
  pr(&mut clear, 1)["commits"]["nodes"][0]["commit"]["status"] = Value::Null;
  let mut bad = graph(1);
  block(&mut bad, 1);
  r.set("graph0", clear.clone());
  r.set("graph1", clear.clone());
  r.set("graph-default", bad);
  r.fail("post1");
  assert!(r.sweep());
  assert!(r.log("stdout").contains("::warning::"));
  assert_eq!(r.log("post").lines().count(), 2);
  assert_eq!(r.log("accepted").lines().count(), 1);
  assert!(r.log("summary").contains("correction unconfirmed"));
  assert!(r.sweep());
  assert!(r.log("accepted").lines().last().unwrap().contains("state=failure"));
  r.set("graph-default", clear);
  assert!(r.sweep());
  assert!(r.log("accepted").lines().last().unwrap().contains("state=success"));
}
#[test]
fn long_same_count_replaces_summary() {
  let r = Run::new(6);
  let mut g = graph(6);
  let mut l = list(6);
  for n in 1..=6 {
    l[0][n - 1]["head"]["sha"] = json!(sha(1));
    pr(&mut g, n)["headRefOid"] = json!(sha(1));
    pr(&mut g, n)["commits"]["nodes"][0]["commit"]["oid"] = json!(sha(1));
  }
  block(&mut g, 1);
  r.set("list-default", l);
  let mut old = g.clone();
  block(&mut old, 4);
  r.set("graph-default", old);
  assert!(r.sweep());
  let post = r.log("post");
  let previous = post.split("description=").nth(1).unwrap().split(" -f").next().unwrap();
  for n in 1..=6 {
    pr(&mut g, n)["commits"]["nodes"][0]["commit"]["status"]["contexts"][0] =
      json!({"context":"PR readiness","state":"FAILURE","description":previous})
  }
  block(&mut g, 5);
  r.set("graph-default", g);
  assert!(r.sweep());
  let next = r.log("post");
  assert_eq!(next.lines().count(), 2);
  assert!(!next.lines().last().unwrap().contains(previous));
}
#[test]
fn other_head_continues() {
  let r = Run::new(2);
  let mut g = graph(2);
  for n in 1..=2 {
    pr(&mut g, n)["commits"]["nodes"][0]["commit"]["status"] = Value::Null;
  }
  r.set("graph-default", g);
  r.fail("post0");
  assert!(r.sweep());
  assert!(r.log("stdout").contains("::warning::"));
  assert!(r.log("accepted").lines().any(|s| s.contains(&sha(2)) && s.contains("state=success")));
}
#[test]
fn stale_head_then_recovery() {
  let r = Run::new(1);
  let mut l = list(1);
  l[0][0]["head"]["sha"] = json!(sha(7));
  r.set("list-default", l);
  assert!(r.sweep());
  let mut g = graph(1);
  pr(&mut g, 1)["headRefOid"] = json!(sha(7));
  pr(&mut g, 1)["commits"]["nodes"][0]["commit"] = json!({"oid":sha(7),"status":null});
  r.set("graph-default", g);
  assert!(r.sweep());
  let log = r.log("post");
  assert!(log.lines().all(|p| p.contains(&sha(7))));
  assert!(log.contains("state=pending") && log.contains("state=success"));
}
#[test]
fn swap_or_bad_tail_never_green() {
  for fault in [
    "duplicate",
    "short",
    "total",
    "head",
    "base",
    "cursor",
    "merge",
    "error",
    "commit",
    "missing",
    "null",
    "resolution",
    "identity",
  ] {
    let r = Run::new(1);
    paged(&r, false);
    let mut g: Value = serde_json::from_str(&r.log("graph1")).unwrap();
    let p = pr(&mut g, 1);
    match fault {
      | "duplicate" => p["reviewThreads"]["nodes"][0]["id"] = json!("1"),
      | "short" => p["reviewThreads"]["nodes"] = json!([]),
      | "total" => p["reviewThreads"]["totalCount"] = json!(102),
      | "head" => p["headRefOid"] = json!(sha(2)),
      | "base" => p["baseRef"]["target"]["oid"] = json!(sha(2)),
      | "cursor" => p["reviewThreads"]["pageInfo"] = json!({"hasNextPage":true,"endCursor":"x"}),
      | "merge" => p["mergeable"] = json!("CONFLICTING"),
      | "error" => g["errors"] = json!([{}]),
      | "commit" => p["commits"]["nodes"][0]["commit"]["oid"] = json!(sha(9)),
      | "missing" => *p = Value::Null,
      | "null" => p["reviewThreads"]["nodes"][0]["isResolved"] = Value::Null,
      | "resolution" => p["reviewThreads"]["nodes"][0]["isResolved"] = json!(false),
      | _ => p["reviewThreads"]["nodes"][0]["id"] = json!("replacement"),
    }
    for i in (1..12).step_by(2) {
      r.set(&format!("graph{i}"), g.clone());
    }
    assert!(r.sweep());
    let log = r.log("post");
    assert!(!log.contains("state=success") && !log.is_empty(), "{fault}");
    if matches!(fault, "total" | "head" | "base" | "merge" | "error" | "commit") {
      assert!(log.contains("state=pending"), "{fault}");
    }
  }
}
#[test]
fn race_before_after_and_lag() {
  for before in [true, false] {
    for initially_blocked in [true, false] {
      let r = Run::new(1);
      let mut g = graph(1);
      pr(&mut g, 1)["commits"]["nodes"][0]["commit"]["status"] = Value::Null;
      let mut b = g.clone();
      block(&mut b, 1);
      let (a, z) = if initially_blocked { (b, g) } else { (g, b) };
      r.set("graph0", a.clone());
      if !before {
        r.set("graph1", a)
      }
      r.set("graph-default", z);
      assert!(r.sweep());
      let posts = r.log("post");
      assert_eq!(posts.lines().count(), if before { 1 } else { 2 });
      assert!(posts.lines().last().unwrap().contains(if initially_blocked { "state=success" } else { "state=failure" }))
    }
  }
}
#[test]
fn readiness_docs_contract() {
  let docs = fs::read_to_string("../../../.github/workflows/README.md").unwrap();
  // `main` requires only CI Success (#1269), so the documentation must not call PR readiness required.
  assert!(docs.contains("`PR readiness` is not a required check on `main`. Branch protection requires only `CI Success`,"));
  assert!(!docs.contains("`PR readiness` is a required check") && !docs.contains("required `PR readiness` status"));
  let docs_ja = fs::read_to_string("../../../.github/workflows/README.ja.md").unwrap();
  assert!(docs_ja.contains("`PR readiness` は `main` の必須チェックではありません。"));
  assert!(!docs.contains("Never add it to required checks"));
  let writer = include_str!("../../../../.github/workflows/pr-readiness.yml");
  assert!(writer.contains("merge_group:") && !writer.contains("merge-line"));
}
#[test]
fn limits_and_origin() {
  use pr_readiness_domain::quota_allows;
  for (calls, seconds, ordinary, correction) in [
    (159, 399, true, true),
    (160, 399, false, true),
    (199, 479, false, true),
    (200, 0, false, false),
    (0, 480, false, false),
    (0, 400, false, true),
  ] {
    assert_eq!(quota_allows(calls, seconds, false), ordinary);
    assert_eq!(quota_allows(calls, seconds, true), correction);
  }
  let yaml = include_str!("../../../../.github/workflows/pr-readiness.yml");
  let (build, writer) = yaml.split_once("  reconcile:").unwrap();
  assert!(
    build.contains("commits/main") && build.contains("tarball/$SOURCE") && build.contains("steps.source.outputs.main")
  );
  assert!(
    build.contains("commits/main")
      && !build.contains("statuses: write")
      && yaml.contains("merge_group:")
      && !yaml.contains("workflow_run.id")
      && !yaml.contains("head_sha")
  );
  assert!(writer.contains("needs.trusted-build.outputs.digest") && writer.contains("needs.trusted-build.outputs.main"));
  assert!(writer.find("sha256sum --check").unwrap() < writer.find(" reconcile\x27").unwrap());
  assert!(build.contains("github.run_attempt") && !writer.contains("github.run_attempt"));
  let signal = include_str!("../../../../.github/workflows/pr-review-signal.yml");
  assert!(signal.contains("permissions: {}") && !signal.contains("artifact"));
}
#[test]
fn explicit_multipage_recovery() {
  let r = Run::new(1);
  paged(&r, false);
  assert!(r.sweep());
  assert_eq!(r.log("graph").lines().count(), 6);
  assert!(r.log("accepted").contains("state=pending"));
  let mut g = graph(1);
  pr(&mut g, 1)["commits"]["nodes"][0]["commit"]["status"] = Value::Null;
  for i in 6..12 {
    r.set(&format!("graph{i}"), g.clone())
  }
  assert!(r.sweep());
  assert!(r.log("accepted").lines().last().unwrap().contains("state=success"));
}
#[test]
fn conflict_with_incomplete_review() {
  let r = Run::new(1);
  let mut g = graph(1);
  block(&mut g, 1);
  pr(&mut g, 1)["reviewThreads"]["nodes"][0]["isResolved"] = Value::Null;
  pr(&mut g, 1)["mergeable"] = json!("CONFLICTING");
  r.set("graph-default", g);
  assert!(r.sweep());
  assert!(r.log("post").contains("Merge conflict, unresolved count unknown"));
}
#[test]
fn malformed_ack_is_uncertain() {
  let r = Run::new(1);
  let mut g = graph(1);
  pr(&mut g, 1)["commits"]["nodes"][0]["commit"]["status"] = Value::Null;
  r.set("graph0", g.clone());
  r.set("graph1", g.clone());
  r.set("post0", json!({"state":"success","context":"other"}));
  block(&mut g, 1);
  r.set("graph-default", g);
  assert!(r.sweep());
  assert!(r.log("stdout").contains("::warning::"));
  assert!(r.log("summary").contains("response lost"));
  assert!(r.log("accepted").lines().last().unwrap().contains("state=failure"));
}
#[test]
fn lean_vectors() {
  use pr_readiness_domain::*;
  let mut actual = Vec::new();
  for state in ["MERGEABLE", "CONFLICTING", "UNKNOWN", "INVALID"] {
    for paged in [false, true] {
      for blocked in [false, true] {
        let mut t = Threads::default();
        if paged {
          t.page(2, vec![("a".into(), true)], true, Some("next")).unwrap();
        }
        t.page(if paged { 2 } else { 1 }, vec![("b".into(), !blocked)], false, None).unwrap();
        actual.push(t.verdict(state).0.to_string());
      }
    }
  }
  for initial in [false, true] {
    for short in [false, true] {
      for equal in [false, true] {
        let current = Heads::from([(1, sha(1))]);
        let other = Heads::new();
        let previous = if initial {
          None
        } else if equal {
          Some(&current)
        } else {
          Some(&other)
        };
        actual.push(confirmed(usize::from(!initial), !short, &current, previous).to_string());
      }
    }
  }
  for n in [0, 159, 160, 199, 200] {
    for t in [0, 399, 400, 479, 480] {
      for c in [false, true] {
        actual.push(quota_allows(n, t, c).to_string())
      }
    }
  }
  for state in ["success", "failure", "error", "pending"] {
    for echo in [false, true] {
      let row = Row {
        number: 1,
        base: sha(9),
        status: Status(state, "detail".into()),
        previous: echo.then(|| (state.to_owned(), "#1 detail".into())),
        cleared: false,
      };
      let mut j = Journal::default();
      j.record("h", Status(state, "#1 detail".into()), false, false);
      let correction = j.correction("h", Some(&[row]), |_| unreachable!());
      actual.push(correction.unwrap_or_else(|| j.acknowledged["h"].clone()).0.to_string());
    }
  }
  for used in [104, 105, 106] {
    for ms in [100000, 100001] {
      for reserved in [83, 84] {
        actual.push(admits(used, ms, SLOT_MS, reserved, 11, false).to_string())
      }
    }
  }
  for slot in [slot_ms(Call::Write, 0), slot_ms(Call::Read, 0), slot_ms(Call::Read, 2_000)] {
    for ms in [383_000, 385_000, 386_000, 388_000] {
      for reserved in [0, 21] {
        actual.push(admits(0, ms, slot, reserved, 0, false).to_string())
      }
    }
  }
  for call in [Call::Read, Call::Write] {
    for failure in [Failure::TimedOut, Failure::Transient, Failure::Fatal] {
      for attempt in [Attempt::First, Attempt::Second, Attempt::Third] {
        actual.push(retry(call, failure, attempt).map_or("none".into(), |(next, wait)| format!("{next:?} {wait}")))
      }
    }
  }
  let expected = include_str!("../../pr-readiness-domain/proofs/PrReadiness.txt")
    .lines()
    .map(|s| s.strip_prefix("case ").unwrap())
    .collect::<Vec<_>>();
  assert_eq!(actual, expected);
}
#[test]
fn membership_before_publish_in_both_orders() {
  for blocker in [1, 2] {
    for move_head in [true, false] {
      let r = Run::new(2);
      let mut l = list(2);
      let mut g = graph(2);
      for n in 1..=2 {
        l[0][n - 1]["head"]["sha"] = json!(sha(9));
        pr(&mut g, n)["headRefOid"] = json!(sha(9));
        pr(&mut g, n)["commits"]["nodes"][0]["commit"] = json!({"oid":sha(9),"status":null});
      }
      block(&mut g, blocker);
      r.set("list0", l.clone());
      r.set("graph0", g.clone());
      if move_head {
        l[0][blocker - 1]["head"]["sha"] = json!(sha(8));
        pr(&mut g, blocker)["headRefOid"] = json!(sha(8));
        pr(&mut g, blocker)["commits"]["nodes"][0]["commit"]["oid"] = json!(sha(8))
      } else {
        l[0].as_array_mut().unwrap().remove(blocker - 1);
      }
      r.set("list-default", l);
      r.set("graph-default", g);
      assert!(r.sweep());
      let log = r.log("post");
      let old = log.lines().filter(|v| v.contains(&sha(9))).collect::<Vec<_>>();
      assert_eq!(old.len(), 1);
      assert!(old[0].contains("state=success"));
      assert_eq!(log.contains("state=failure"), move_head);
    }
  }
}
#[test]
fn repeated_cursor_and_full_recovery() {
  let r = Run::new(1);
  paged(&r, false);
  for i in 0..12 {
    let mut g: Value = serde_json::from_str(&r.log(&format!("graph{i}"))).unwrap();
    let t = &mut pr(&mut g, 1)["reviewThreads"];
    t["totalCount"] = json!(220);
    t["pageInfo"] = json!({"hasNextPage":true,"endCursor":"x"});
    r.set(&format!("graph{i}"), g);
  }
  assert!(r.sweep());
  assert!(r.log("post").contains("state=error"));
  let mut g = graph(1);
  pr(&mut g, 1)["commits"]["nodes"][0]["commit"]["status"] = Value::Null;
  for i in 6..12 {
    r.set(&format!("graph{i}"), g.clone());
  }
  assert!(r.sweep());
  assert!(r.log("post").lines().last().unwrap().contains("state=success"));
}
#[test]
fn quota_138_distinct_heads() {
  let r = Run::new(138);
  let mut g = graph(138);
  for n in 1..=138 {
    pr(&mut g, n)["commits"]["nodes"][0]["commit"]["status"] = Value::Null;
  }
  r.set("graph-default", g.clone());
  r.fail("list4");
  assert!(!r.sweep());
  let log = r.log("accepted");
  let successes = log.lines().filter(|s| s.contains("state=success")).count();
  let errors = log.lines().filter(|s| s.contains("state=pending")).count();
  eprintln!(
    "success={successes}, correction={errors}, left={}, scans={}, graph={}",
    successes - errors,
    r.log("list").lines().count(),
    r.log("graph").lines().count()
  );
  assert_eq!(errors, successes);
  assert!(successes > 0 && successes <= 83);
  assert_eq!(r.log("list").lines().count(), 5);
  assert!(r.log("summary").contains("not sent"));
  assert!(!r.log("summary").contains("response lost"));
  for n in 1..=successes {
    assert!(log.lines().any(|s| s.contains(&sha(n)) && s.contains("state=pending")))
  }
  let prior = log.lines().count();
  assert_eq!(r.exit_code("workflow_run", json!({"action":"completed"})), 0, "{}", r.log("stderr"));
  assert!(r.log("stdout").contains("::warning::"));
  let next = r.log("accepted");
  let fresh = next.lines().skip(prior).count();
  assert!(fresh > 0 && fresh <= 83);
  let mut current = graph(138);
  for n in fresh + 1..=138 {
    pr(&mut current, n)["commits"]["nodes"][0]["commit"]["status"] = Value::Null;
  }
  r.set("graph-default", current);
  assert!(r.sweep());
  assert_eq!(r.log("accepted").lines().skip(prior).count(), 138);
}
#[test]
fn writer_retry_uses_build_identity() {
  let yaml = include_str!("../../../../.github/workflows/pr-readiness.yml");
  let (build, writer) = yaml.split_once("  reconcile:").unwrap();
  assert!(build.contains("steps.package.outputs.artifact-id"));
  assert!(writer.contains("needs.trusted-build.outputs.attempt") && !writer.contains("github.run_attempt"));
  assert!(writer.contains("artifact-ids:") && writer.contains("needs.trusted-build.outputs.artifact"));
}
#[test]
fn reservation_edges() {
  use pr_readiness_domain::{admits, SLOT_MS};
  // 22 reads, 82 posted, then the 83rd requires a reread and 83 corrections.
  assert!(admits(104, 0, SLOT_MS, 83, 11, false));
  assert!(!admits(105, 0, SLOT_MS, 84, 11, false));
  assert!(admits(105, 100_000, SLOT_MS, 83, 11, false));
  assert!(!admits(105, 100_001, SLOT_MS, 83, 11, false));
  assert!(admits(148, 352_000, SLOT_MS, 1, 11, false));
  assert!(!admits(149, 352_000, SLOT_MS, 1, 11, false));
  assert!(!admits(148, 352_001, SLOT_MS, 1, 11, false));
  assert!(admits(199, 476_000, SLOT_MS, 0, 0, true));
  assert!(!admits(199, 476_001, SLOT_MS, 0, 0, true));
  assert!(!admits(199, 0, SLOT_MS, 1, 0, true));
  assert!(!admits(0, 0, SLOT_MS, usize::MAX, usize::MAX, false));
}
#[test]
fn expanded_reread_cannot_consume_corrections() {
  let r = Run::new(138);
  let mut g = graph(138);
  for n in 1..=138 {
    pr(&mut g, n)["commits"]["nodes"][0]["commit"]["status"] = Value::Null
  }
  r.set("graph-default", g);
  // The original reread needs 11 calls. A listing expansion now needs more.
  r.set("list4", list(401));
  r.set("list5", list(401));
  fs::write(r.0.join("post0"), "lost").unwrap();
  assert!(r.sweep());
  assert!(r.log("stdout").contains("::warning::"));
  let accepted = r.log("accepted");
  let greens = accepted.lines().filter(|s| s.contains("state=success")).count();
  assert!(greens > 0);
  assert_eq!(accepted.lines().filter(|s| s.contains("state=pending")).count(), greens);
  assert!(r.log("summary").contains("response lost"));
  assert!(r.log("summary").contains("not sent"));
  assert!(!r.log("summary").contains("correction unavailable"));
}
#[test]
fn artifact_retry_boundaries() {
  use std::{io::Write, process::Stdio};
  let yaml = include_str!("../../../../.github/workflows/pr-readiness.yml");
  let (build, writer) = yaml.split_once("  reconcile:").unwrap();
  assert!(build.contains("attempt=$GITHUB_RUN_ATTEMPT") && build.contains("steps.identity.outputs.attempt"));
  assert!(writer.contains("artifact-ids: \x24{{ needs.trusted-build.outputs.artifact }}"));
  assert!(
    writer.contains("test -n \"$ARTIFACT_ID\"") && !writer.contains("run-id:") && !writer.contains("github-token:")
  );
  assert!(writer.contains("BINARY: pr-readiness-\x24{{ github.run_id }}-\x24{{ needs.trusted-build.outputs.attempt }}-\x24{{ needs.trusted-build.outputs.main }}"));
  let r = Run::new(0);
  let binary = |run, attempt, source| format!("pr-readiness-{run}-{attempt}-{source}");
  let original = binary(777, 1, sha(11));
  let full = binary(777, 2, sha(22));
  fs::write(r.0.join(&original), b"abc").unwrap();
  let verify = |file: &str, digest: &str| {
    let mut proc = Command::new("sha256sum")
      .args(["--check", "--strict", "-"])
      .current_dir(&r.0)
      .stdin(Stdio::piped())
      .stdout(Stdio::null())
      .stderr(Stdio::null())
      .spawn()
      .unwrap();
    writeln!(proc.stdin.take().unwrap(), "{digest}  {file}").unwrap();
    proc.wait().unwrap().success()
  };
  let digest = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
  assert!(verify(&original, digest)); // writer retry, producer still at attempt 1
  assert!(!verify(&binary(778, 1, sha(11)), digest));
  assert!(!verify(&binary(777, 2, sha(11)), digest));
  assert!(!verify(&binary(777, 1, sha(22)), digest));
  assert!(!verify(&original, ""));
  assert!(!verify(&full, digest));
  fs::write(r.0.join(&full), b"abc").unwrap();
  assert!(verify(&full, digest));
  fs::write(r.0.join(&original), b"abd").unwrap();
  assert!(!verify(&original, digest));
}
#[test]
fn both_events_select_complete_suite() {
  let tests = include_str!("../../../../.github/workflows/pr-readiness-tests.yml");
  let triggers = tests.split_once("\non:\n").unwrap().1.split_once("permissions:").unwrap().0;
  for event in ["pull_request", "merge_group"] {
    assert!(triggers.contains(&format!("  {event}:\n  ")));
  }
  assert_ready_guard(tests);
  assert!(tests.lines().any(|line| line.ends_with(" -p pr-readiness-domain -p xtask-domain")));
  assert!(tests.lines().any(|line| line.ends_with(" -p xtask --test pr_readiness")));
}

#[test]
fn drafts_run_the_same_readiness_suite_in_the_ci_selector() {
  let ci: Value = pr_signal_yaml::parse(include_bytes!("../../../../.github/workflows/ci.yml")).unwrap();
  let ready: Value =
    pr_signal_yaml::parse(include_bytes!("../../../../.github/workflows/pr-readiness-tests.yml")).unwrap();
  let steps = ci["jobs"]["pr-ci-jobs"]["steps"].as_array().unwrap();
  let suite = ready["jobs"]["readiness-tests"]["steps"].as_array().unwrap();
  // Drafts run on GitHub's runner, whose image has Node.js; the light pool's has none (#3396).
  let readiness: Vec<&Value> = suite[1..]
    .iter()
    .filter(|step| !step["uses"].as_str().is_some_and(|uses| uses.starts_with("actions/setup-node@")))
    .collect();
  for (step, actual) in readiness.iter().zip(&steps[steps.len() - readiness.len()..]) {
    let mut draft = (*step).clone();
    draft["if"] = json!("github.event_name == 'pull_request' && github.event.pull_request.draft");
    assert_eq!(actual, &draft);
  }
}

mod trusted_build_extract {
  use std::{
    collections::BTreeSet,
    env, fs,
    path::{Path, PathBuf},
    process::Command,
  };

  fn repo() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..").canonicalize().unwrap()
  }

  // Each trusted-build `tar` pattern must be `*/<dir>/*`, which extracts `<dir>/` once the tarball's
  // top directory is stripped.
  fn workflow_dirs() -> Vec<String> {
    let yaml = include_str!("../../../../.github/workflows/pr-readiness.yml");
    let line = yaml.lines().find_map(|line| line.trim().strip_prefix("- run: tar ")).unwrap();
    let words = shlex::split(line).unwrap();
    let (flags, patterns) = words.split_at(4);
    assert_eq!(flags, ["-xzf", "main.tar.gz", "--strip-components=1", "--wildcards"]);
    let dir = |p: &String| Some(p.strip_prefix("*/")?.strip_suffix("*")?.to_owned());
    let plain = |d: &String| d.ends_with('/') && !d.contains(['*', '?', '[', '\\']);
    let dirs: Vec<_> = patterns.iter().filter_map(dir).filter(plain).collect();
    assert_eq!(dirs.len(), patterns.len(), "{patterns:?}");
    dirs
  }

  fn path_deps(manifest: &toml::Table) -> Vec<String> {
    let mut tables: Vec<&toml::Table> = vec![manifest];
    tables.extend(manifest.get("workspace").and_then(|w| w.as_table()));
    let targets = manifest.get("target").and_then(|t| t.as_table());
    tables.extend(targets.into_iter().flat_map(|t| t.values()).filter_map(|t| t.as_table()));
    let kinds = ["dependencies", "dev-dependencies", "build-dependencies"];
    let deps = tables.into_iter().flat_map(|t| kinds.iter().filter_map(|k| t.get(*k)?.as_table()));
    deps.flat_map(|d| d.values()).filter_map(|d| Some(d.get("path")?.as_str()?.to_owned())).collect()
  }

  fn reached_dirs() -> BTreeSet<PathBuf> {
    let mut seen = BTreeSet::new();
    let mut queue = vec![repo().join("tools/xtask")];
    while let Some(dir) = queue.pop() {
      let dir = dir.canonicalize().unwrap();
      if !seen.insert(dir.clone()) {
        continue;
      }
      let manifest: toml::Table = fs::read_to_string(dir.join("Cargo.toml")).unwrap().parse().unwrap();
      let members = manifest.get("workspace").and_then(|w| w.get("members")).and_then(|m| m.as_array());
      queue.extend(members.into_iter().flatten().map(|m| dir.join(m.as_str().unwrap())));
      queue.extend(path_deps(&manifest).into_iter().map(|p| dir.join(p)));
    }
    seen
  }

  fn extracted(dirs: &[String]) -> Vec<String> {
    let out = Command::new("git").args(["ls-files", "-z"]).current_dir(repo()).output().unwrap();
    assert!(out.status.success());
    let files = String::from_utf8(out.stdout).unwrap();
    let keep = |f: &&str| dirs.iter().any(|d| f.starts_with(d.as_str()));
    files.split('\0').filter(|f| !f.is_empty()).filter(keep).map(str::to_owned).collect()
  }

  fn metadata_in_extract(dirs: &[String]) -> std::process::Output {
    let root = tempfile::tempdir().unwrap();
    for file in extracted(dirs) {
      let to = root.path().join(&file);
      fs::create_dir_all(to.parent().unwrap()).unwrap();
      fs::copy(repo().join(&file), to).unwrap();
    }
    Command::new(env::var("CARGO").unwrap())
      .args(["metadata", "--locked", "--offline", "--no-deps", "--format-version", "1", "--manifest-path"])
      .arg(root.path().join("tools/xtask/Cargo.toml"))
      .output()
      .unwrap()
  }

  #[test]
  fn extract_covers_every_local_dependency_directory() {
    let (repo, dirs) = (repo(), workflow_dirs());
    let extracted: BTreeSet<_> = extracted(&dirs).into_iter().collect();
    for dir in reached_dirs() {
      let manifest = dir.join("Cargo.toml").strip_prefix(&repo).unwrap().to_str().unwrap().to_owned();
      assert!(extracted.contains(&manifest), "pr-readiness.yml tar extracts only {dirs:?} and misses {manifest}");
    }
  }

  #[test]
  fn extract_loads_the_xtask_workspace() {
    let legacy = metadata_in_extract(&["tools/xtask/".to_owned()]);
    assert!(!legacy.status.success());
    assert!(String::from_utf8_lossy(&legacy.stderr).contains("tools/quint-shards-domain/Cargo.toml"));
    let fixed = metadata_in_extract(&workflow_dirs());
    assert!(fixed.status.success(), "{}", String::from_utf8_lossy(&fixed.stderr));
  }
}

mod budget_trace {
  use quint_connect::runner::{run_test, Config as ReplayConfig, RunConfig};
  use quint_connect::*;
  use std::{cell::Cell, rc::Rc};

  use crate::{graph, pr, Run, Value};
  #[derive(Clone, Debug, Default, PartialEq, Eq, serde::Deserialize)]
  struct Counts {
    phase: usize,
    sent: usize,
    corrected: usize,
  }
  #[derive(Default)]
  struct Replay {
    run: Option<Run>,
    counts: Counts,
    offset: usize,
    drop_last: bool,
    observed_phase: Rc<Cell<usize>>,
  }
  impl State<Replay> for Counts {
    fn from_driver(driver: &Replay) -> Result<Self> {
      Ok(driver.counts.clone())
    }
  }
  impl Replay {
    fn observe(&mut self, phase: usize) {
      self.observed_phase.set(phase);
      let r = self.run.as_ref().unwrap();
      let mut g = graph(138);
      let first = if phase == 3 { self.counts.sent + 1 } else { 1 };
      for n in first..=138 {
        pr(&mut g, n)["commits"]["nodes"][0]["commit"]["status"] = Value::Null;
      }
      r.set("graph-default", g);
      assert_eq!(r.sweep(), phase != 1);
      let log = r.log("accepted");
      let rows = &log[self.offset..];
      self.offset = log.len();
      self.counts = Counts {
        phase,
        sent: rows.lines().filter(|line| line.contains("state=success")).count(),
        corrected: rows.lines().filter(|line| line.contains("state=pending")).count(),
      };
    }
  }
  impl Driver for Replay {
    type State = Counts;

    fn step(&mut self, step: &Step) -> Result {
      switch!(step{
      init=>{let r=Run::new(138);r.fail("list4");if self.drop_last{r.fail("post165")}self.run=Some(r);self.offset=0;self.counts=Counts::default();},
      failedRead=>self.observe(1),
      partial=>self.observe(2),
      recover=>self.observe(3),
      deferredUpdate=>{let (sent,corrected)=crate::deferred_shared(138,true,false);self.counts=Counts{phase:4,sent,corrected};}
      })
    }
  }
  #[quint_run(spec = "../specs/pr_readiness_budget.qnt", max_samples = 1, max_steps = 4)]
  fn full_recovery() -> impl Driver {
    Replay::default()
  }
  #[test]
  fn detects_missing_correction() {
    let driver = Replay { drop_last: true, ..Default::default() };
    let observed = Rc::clone(&driver.observed_phase);
    let config = ReplayConfig {
      test_name: "missing-correction".into(),
      gen_config: RunConfig {
        spec: "../specs/pr_readiness_budget.qnt".into(),
        main: None,
        init: None,
        step: None,
        max_samples: Some(1),
        max_steps: Some(1),
        seed: "0x561".into(),
      },
    };
    let err = run_test(driver, config).expect_err("mutant survived");
    assert!(err.to_string().contains("State invariant failed"), "{err:#}");
    assert_eq!(observed.get(), 1, "the dropped correction must diverge at failedRead");
  }
}

fn deferred_shared(size: usize, lost_list: bool, reject: bool) -> (usize, usize) {
  let r = Run::new(138);
  let mut first = graph(138);
  for n in 1..=83 {
    pr(&mut first, n)["commits"]["nodes"][0]["commit"]["status"] = Value::Null;
  }
  r.set("graph-default", first);
  let mut members = list(size);
  members[0][83]["head"]["sha"] = json!(sha(1));
  for i in 4..6 {
    r.set(&format!("list{i}"), members.clone());
  }
  let mut second = graph(size);
  pr(&mut second, 84)["headRefOid"] = json!(sha(1));
  pr(&mut second, 84)["commits"]["nodes"][0]["commit"]["oid"] = json!(sha(1));
  block(&mut second, 2);
  let end = 14 + size.div_ceil(20);
  for i in 14..end {
    r.set(&format!("graph{i}"), second.clone());
  }
  if lost_list {
    r.fail("list6")
  } else {
    r.set("list6", list(1));
    let mut third = graph(1);
    block(&mut third, 1);
    r.set(&format!("graph{end}"), third);
  }
  if reject {
    r.fail("post84");
  }
  assert_eq!(r.sweep(), !lost_list);
  let summary = r.log("summary");
  assert!(summary.contains("API invocations 200 "));
  let posts = r.log("post");
  let lines = posts.lines().collect::<Vec<_>>();
  eprintln!(
    "size={size} lost={lost_list} reject={reject} {} {:?}",
    summary.lines().last().unwrap(),
    summary.lines().filter(|s| s.contains(&sha(1)) && s.contains("published")).collect::<Vec<_>>()
  );
  assert_eq!(lines.iter().filter(|s| s.contains("state=success")).count(), 83);
  assert!(summary.contains("published success → success not sent"));
  assert!(lines[83].contains(&sha(2)) && lines[83].contains("state=failure"));
  let state = if size == 120 && !lost_list { "state=failure" } else { "state=pending" };
  assert!(lines.iter().skip(84).any(|s| s.contains(&sha(1)) && s.contains(state)), "A escaped correction");
  assert_eq!(lines.iter().filter(|s| s.contains(&sha(1))).count(), 2);
  if state == "state=pending" {
    assert_eq!(lines.iter().filter(|s| s.contains(state)).count(), 82);
  }
  assert_eq!(summary.contains("correction unconfirmed"), reject);
  let accepted = r.log("accepted");
  let counts = (
    accepted.lines().filter(|l| l.contains("state=success")).count(),
    accepted.lines().filter(|l| !l.contains("state=success")).count(),
  );
  assert!(!summary.contains("correction unavailable"));
  if reject {
    assert_eq!(r.log("accepted").lines().filter(|s| s.contains(&sha(1))).count(), 1);
    r.set("list-default", list(1));
    let mut blocked = graph(1);
    block(&mut blocked, 1);
    r.set("graph-default", blocked);
    assert!(r.sweep());
    assert!(r.log("accepted").lines().last().unwrap().contains("state=failure"));
    let mut clear = graph(1);
    pr(&mut clear, 1)["commits"]["nodes"][0]["commit"]["status"] = Value::Null;
    r.set("graph-default", clear);
    assert!(r.sweep());
    assert!(r.log("accepted").lines().last().unwrap().contains("state=success"));
  }
  counts
}
#[test]
fn deferred_listing_lost() {
  deferred_shared(138, true, false);
}
#[test]
fn deferred_blocker_read_exhausted() {
  deferred_shared(138, false, false);
}
#[test]
fn deferred_blocker_confirmed() {
  deferred_shared(120, false, false);
}
#[test]
fn deferred_rejected_recovery() {
  deferred_shared(120, false, true);
  deferred_shared(138, true, true);
}

#[test]
fn timeout_before_ack_and_late_acceptance() {
  for behavior in ["delay", "late"] {
    let r = Run::new(1);
    let mut g = graph(1);
    pr(&mut g, 1)["commits"]["nodes"][0]["commit"]["status"] = Value::Null;
    for i in 0..2 {
      r.set(&format!("graph{i}"), g.clone());
    }
    let mut blocked = graph(1);
    block(&mut blocked, 1);
    r.set("graph-default", blocked);
    fs::write(r.0.join("post0"), behavior).unwrap();
    assert!(r.sweep());
    assert!(r.log("stdout").contains("::warning::"));
    assert!(r.log("summary").contains("success response lost or rejected → published failure"));
    assert!(r.log("accepted").lines().last().unwrap().contains("state=failure"));
    assert!(r.sweep());
    let states = r.log("accepted").lines().map(|l| l.contains("state=success")).collect::<Vec<_>>();
    if behavior == "late" {
      assert_eq!(states, [false, true, false]);
    } else {
      assert_eq!(states, [true, false, false]);
    }
  }
}
#[test]
fn scheduled_sweep_tracks_retargeting_into_and_out_of_main() {
  let r = Run::new(1);
  let mut members = list(2);
  members[0][1]["head"]["sha"] = json!(sha(1));
  let mut joined = graph(2);
  pr(&mut joined, 2)["headRefOid"] = json!(sha(1));
  pr(&mut joined, 2)["commits"]["nodes"][0]["commit"]["oid"] = json!(sha(1));
  block(&mut joined, 2);
  assert!(r.trigger("schedule", json!({})));
  assert!(r.log("post").is_empty());
  r.set("list-default", members);
  r.set("graph-default", joined);
  assert!(r.trigger("schedule", json!({})));
  let mut remaining = graph(1);
  pr(&mut remaining, 1)["commits"]["nodes"][0]["commit"]["status"]["contexts"][0]["state"] = json!("FAILURE");
  r.set("list-default", list(1));
  r.set("graph-default", remaining);
  assert!(r.trigger("schedule", json!({})));
  let log = r.log("accepted");
  let posts = log.lines().collect::<Vec<_>>();
  assert_eq!(posts.len(), 2);
  assert!(posts.iter().all(|post| post.contains(&sha(1))));
  assert!(posts[0].contains("state=failure") && posts[0].contains("#2 No conflict, 1 unresolved review thread"));
  assert!(posts[1].contains("state=success") && posts[1].contains("#1 No conflict, 0 unresolved review threads"));
}

mod support {
  mod delivery;
  mod merge_group;
  mod publication;
  mod reconcile;
  mod retry;
}

#[test]
fn secondary_limit_never_posts_error() {
  let r = Run::new(1);
  fs::write(r.0.join("graph-default"), "stderr:gh: secondary rate limit (HTTP 403)").unwrap();
  assert!(r.sweep());
  assert!(r.log("accepted").contains("state=pending"), "{}", r.log("accepted"));
}

#[test]
fn transient_read_preserves_prior_failure_across_status_pages() {
  let r = Run::new(1);
  r.set("prior1", json!(vec![json!({"context":"other"}); 100]));
  r.set("prior2", json!([{"context":"PR readiness","state":"failure","description":"unresolved"}]));
  fs::write(r.0.join("graph-default"), "stderr:gh: HTTP 503").unwrap();
  assert!(r.sweep());
  assert!(r.log("post").is_empty());
  let mut clean = graph(1);
  pr(&mut clean, 1)["commits"]["nodes"][0]["commit"]["status"]["contexts"][0]["state"] = json!("FAILURE");
  r.set("graph-default", clean);
  assert!(r.sweep());
  assert!(r.log("accepted").contains("state=success"));
}

#[test]
fn unavailable_prior_status_never_overwrites_an_unseen_blocker() {
  let r = Run::new(1);
  r.fail("prior1");
  fs::write(r.0.join("graph-default"), "stderr:gh: HTTP 429").unwrap();
  assert!(!r.sweep());
  assert!(r.log("post").is_empty());
  assert!(r.log("summary").contains("prior status unavailable"));
}

#[test]
fn recalculating_preserves_existing_failure() {
  let r = Run::new(1);
  let mut pending = graph(1);
  pr(&mut pending, 1)["mergeable"] = json!("UNKNOWN");
  pr(&mut pending, 1)["commits"]["nodes"][0]["commit"]["status"]["contexts"][0]["state"] = json!("FAILURE");
  r.set("graph-default", pending);
  assert!(r.sweep());
  assert!(r.log("post").is_empty());
}

#[test]
fn interrupted_tail_keeps_first_page_blocker() {
  for blocked in [false, true] {
    let r = Run::new(1);
    paged(&r, false);
    for index in (0..6).step_by(2) {
      let key = format!("graph{index}");
      let mut first: Value = serde_json::from_str(&r.log(&key)).unwrap();
      pr(&mut first, 1)["reviewThreads"]["nodes"][0]["isResolved"] = json!(!blocked);
      r.set(&key, first);
      fs::write(r.0.join(format!("graph{}", index + 1)), "stderr:gh: HTTP 502").unwrap();
    }
    assert!(r.sweep());
    assert!(r.log("accepted").contains(if blocked { "state=failure" } else { "state=pending" }));
  }
}
