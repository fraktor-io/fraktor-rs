// SPDX-License-Identifier: Apache-2.0
use draft_ready::{reconcile, Failure, Nodes, Snapshot};
use serde_json::{json, Value};

fn job(name: &str, workflow: &str) -> Value {
    json!({"__typename":"CheckRun","name":name,"status":"COMPLETED","conclusion":"SUCCESS",
        "checkSuite":{"app":{"slug":"github-actions"},"workflowRun":{
            "event":"pull_request","workflow":{"name":workflow}}}})
}

fn snapshot(v: &Value) -> Snapshot {
    let mut s = Snapshot {
        pr: json!({"state":if v["open"]==true {"OPEN"} else {"CLOSED"}, "isDraft":v["draft"],
            "baseRefName":if v["main"]==true {"main"} else {"release"},
            "headRepository":{"nameWithOwner":if v["local"]==true {"fraktor-io/fraktor-rs"} else {"fork/repo"}},
            "headRefOid":"live", "commits":{"nodes":[{"commit":{"oid":"live"}}]},
            "timelineItems":{"nodes":[]}}),
        labels: Nodes::new(),
        checks: Nodes::new(),
    };
    if v["merge"] != "MISSING" {
        s.pr["mergeable"] = v["merge"].clone();
    }
    if v["held"] == true {
        s.labels.insert("hold".into(), json!({"name":"Merge-Hold"}));
    }
    if v["returned"] == true {
        s.pr["timelineItems"]["nodes"] = json!([{"__typename":"ConvertToDraftEvent"}]);
    }
    if v["current"] == false {
        s.pr["headRefOid"] = json!("new");
    }
    for (key, name, wf) in [
        ("fraktor", "Fraktor CI Gate", "Main PR CI"),
        ("quint", "Quint Verify Gate", "Quint Verify"),
        ("lean", "Lean Verify Gate", "Lean Verify"),
        ("docs", "Docs CI Gate", "Docs CI"),
        ("bug", "Bug PR MBT evidence", "Bug PR MBT"),
        ("select", "Run CI / pr-ci-jobs", "Main PR CI"),
        ("detect", "Detect Lean Changes", "Lean Verify"),
        ("spec", "Detect Quint Changes", "Quint Verify"),
        ("doc", "Detect doc changes", "Docs CI"),
        ("fast", "Run CI / fast-gates", "Main PR CI"),
        ("windows", "Run CI / windows", "Main PR CI"),
        ("id", "Run CI / id-allocator", "Main PR CI"),
    ] {
        if v[key] != false {
            s.checks.insert(key.into(), job(name, wf));
        }
    }
    if v["optional"] != "ABSENT" {
        let mut scan = job("Trivy", "Security");
        scan["conclusion"] = v["optional"].clone();
        s.checks.insert("scan".into(), scan);
    }
    if v["external"] != "ABSENT" {
        s.checks.insert(
            "status".into(),
            json!({"__typename":"StatusContext","context":"external","state":v["external"]}),
        );
    }
    if v["prior"] == false || v["latest"] == false {
        let current = s.checks.get_mut("fraktor").unwrap();
        let mut prior = current.clone();
        prior["databaseId"] = json!(1);
        current["databaseId"] = json!(if v["tied"] == true { 1 } else { 2 });
        if v["prior"] == false {
            prior["conclusion"] = json!("FAILURE");
        }
        if v["latest"] == false {
            current["conclusion"] = json!("FAILURE");
        }
        s.checks.insert("prior".into(), prior);
    }
    if v["light"] == false {
        s.checks.get_mut("fast").unwrap()["conclusion"] = json!("FAILURE");
    }
    s
}

fn trace(input: &str) -> Vec<Value> {
    serde_json::from_str(input).unwrap()
}

fn replay(rows: &[Value]) -> Vec<usize> {
    let mut writes = vec![];
    let mut second = false;
    let ids = (0..rows.len())
        .filter(|i| rows[*i]["view"]["act"] == true)
        .map(|i| i.to_string());
    let outcome = reconcile(
        ids,
        true,
        |id| {
            let v = &rows[id.parse::<usize>().unwrap()]["view"];
            if v["fatal"] == true {
                return Err(Failure::Stop);
            }
            if v["readable"] == false || v["complete"] == false {
                return Err(Failure::Skip);
            }
            let mut s = snapshot(v);
            if v["unchanged"] == false {
                if second {
                    s.pr["headRefOid"] = json!("fresh");
                    s.pr["commits"]["nodes"][0]["commit"]["oid"] = json!("fresh");
                }
                second = true;
            }
            Ok(s)
        },
        |id| {
            let i = id.parse::<usize>().unwrap();
            writes.push(i);
            if rows[i]["view"]["ambiguous"] == true {
                return Err(Failure::Skip);
            }
            Ok(())
        },
    );
    assert_eq!(outcome, Err(Failure::Stop));
    for (i, row) in rows
        .iter()
        .enumerate()
        .filter(|(_, row)| row["view"]["act"] == false)
    {
        reconcile(
            ["shadow".into()],
            false,
            |_| Ok(snapshot(&row["view"])),
            |_| {
                writes.push(i);
                Ok(())
            },
        )
        .unwrap();
    }
    writes
}

#[test]
fn draft_ready_replays() {
    let rows = trace(include_str!("decisions.json"));
    assert_eq!(rows.len(), 34);
    assert!(replay(&rows[32..]).is_empty());
    let expected: Vec<_> = rows
        .iter()
        .enumerate()
        .filter(|(_, r)| r["write"] == true)
        .map(|(i, _)| i)
        .collect();
    assert_eq!(replay(&rows), expected);
}

#[test]
fn rejects_ignored_hold_and_retry_after_timeout() {
    let rows = trace(include_str!("decisions.json"));
    let mut without_hold = rows.clone();
    without_hold[4]["view"]["held"] = json!(false);
    let observed = replay(&rows);
    assert_ne!(observed, replay(&without_hold));
    assert_eq!(observed.last(), Some(&30));
    assert!(!observed.contains(&31));
}

#[test]
fn only_completed_trusted_gates_and_successful_light_jobs_pass() {
    let rows = trace(include_str!("decisions.json"));
    let clean = snapshot(&rows[5]["view"]);
    assert!(clean.eligible());
    for key in clean.checks.keys() {
        for (field, bad) in [
            ("status", "QUEUED"),
            ("conclusion", "CANCELLED"),
            ("conclusion", "TIMED_OUT"),
            ("conclusion", "FAILURE"),
            ("conclusion", "SKIPPED"),
            ("conclusion", "NEUTRAL"),
        ] {
            let mut s = snapshot(&rows[5]["view"]);
            s.checks.get_mut(key).unwrap()[field] = json!(bad);
            assert!(!s.eligible(), "{key} {bad}");
        }
    }
    let mut s = clean;
    s.checks.get_mut("lean").unwrap()["checkSuite"]["app"]["slug"] = json!("other");
    assert!(!s.eligible());
}

#[test]
fn docs_and_expected_skips_still_require_successful_statuses() {
    let rows = trace(include_str!("decisions.json"));
    let mut s = snapshot(&rows[5]["view"]);
    for k in ["fast", "windows", "id"] {
        s.checks.get_mut(k).unwrap()["conclusion"] = json!("SKIPPED");
    }
    assert!(!s.eligible());
    s.checks.insert(
        "docs-check".into(),
        job("Run CI / docs-check", "Main PR CI"),
    );
    for (name, result) in [("Lean proofs", "SKIPPED"), ("CodeQL", "NEUTRAL")] {
        let mut c = job(name, "optional");
        c["conclusion"] = json!(result);
        s.checks.insert(name.into(), c);
    }
    assert!(s.eligible());
    s.checks.insert(
        "commit".into(),
        json!({"__typename":"StatusContext","state":"PENDING"}),
    );
    assert!(!s.eligible());
}

#[test]
fn changed_second_read_never_writes_and_auth_failure_stops() {
    let rows = trace(include_str!("decisions.json"));
    for key in ["held", "returned", "draft", "fraktor", "light", "merge"] {
        let mut reads = 0;
        reconcile(
            ["a".into()],
            true,
            |_| {
                reads += 1;
                let mut v = rows[5]["view"].clone();
                if reads == 2 {
                    v[key] = if key == "merge" {
                        json!("CONFLICTING")
                    } else {
                        json!(v[key] == false)
                    };
                }
                Ok(snapshot(&v))
            },
            |_| panic!("changed {key}"),
        )
        .unwrap();
        assert_eq!(reads, 2);
    }
    let result = reconcile(
        ["a".into(), "b".into()],
        true,
        |id| {
            assert_eq!(id, "a");
            Err(Failure::Stop)
        },
        |_| panic!(),
    );
    assert_eq!(result, Err(Failure::Stop));
}

fn clean() -> Snapshot {
    snapshot(&trace(include_str!("decisions.json"))[5]["view"])
}

#[test]
fn draft_only_skips_are_optional_but_unsuccessful_runs_block() {
    assert!(clean().eligible());
    for name in [
        "Trivy",
        "cargo-audit",
        "CodSpeed benchmarks",
        "select",
        "Analyze (rust)",
        "Analyze (${{ matrix.language }})",
    ] {
        let mut s = clean();
        for result in [
            "SKIPPED",
            "SUCCESS",
            "FAILURE",
            "TIMED_OUT",
            "CANCELLED",
            "ACTION_REQUIRED",
        ] {
            let mut c = job(name, "optional");
            c["conclusion"] = json!(result);
            s.checks.insert("optional".into(), c);
            assert_eq!(
                s.eligible(),
                matches!(result, "SKIPPED" | "SUCCESS"),
                "{name} {result}"
            );
        }
        s.checks.get_mut("optional").unwrap()["status"] = json!("IN_PROGRESS");
        assert!(!s.eligible());
    }
}

#[test]
fn latest_run_wins_even_when_an_older_tie_disagrees() {
    let mut s = clean();
    let mut old = s.checks["lean"].clone();
    old["databaseId"] = json!(1);
    old["conclusion"] = json!("FAILURE");
    s.checks.insert("old".into(), old.clone());
    let current = s.checks.get_mut("lean").unwrap();
    current["databaseId"] = json!(2);
    assert!(s.eligible());
    old["databaseId"] = json!(2);
    s.checks.insert("tie".into(), old.clone());
    assert!(!s.eligible());
    old["databaseId"] = json!(3);
    s.checks.insert("latest".into(), old);
    assert!(!s.eligible());
    let latest = s.checks.get_mut("latest").unwrap();
    latest["conclusion"] = json!("SUCCESS");
    assert!(s.eligible());
    s.checks.get_mut("latest").unwrap()["status"] = json!("QUEUED");
    assert!(!s.eligible());
}

#[test]
fn tied_ids_use_run_and_suite_times() {
    for path in ["/startedAt", "/completedAt", "/checkSuite/createdAt"] {
        let mut s = clean();
        let mut bad = s.checks["lean"].clone();
        bad["conclusion"] = json!("FAILURE");
        let mut good = s.checks["lean"].clone();
        for (c, t) in [
            (&mut bad, "2026-01-01T00:00:00Z"),
            (&mut good, "2026-01-02T00:00:00Z"),
        ] {
            if path.starts_with("/checkSuite") {
                c["checkSuite"]["createdAt"] = json!(t);
            } else {
                c[&path[1..]] = json!(t);
            }
        }
        s.checks.insert("lean".into(), good);
        s.checks.insert("old".into(), bad);
        assert!(s.eligible(), "{path}");
    }
}

#[test]
fn status_context_and_mergeability_are_independent_vetoes() {
    for state in ["SUCCESS", "FAILURE", "ERROR", "PENDING"] {
        let mut s = clean();
        s.checks.insert(
            "external".into(),
            json!({"__typename":"StatusContext","context":"external","state":state}),
        );
        assert_eq!(s.eligible(), state == "SUCCESS");
    }
    let mut s = clean();
    for state in ["CONFLICTING", "UNKNOWN", "MERGEABLE"] {
        s.pr["mergeable"] = json!(state);
        assert_eq!(s.eligible(), state == "MERGEABLE");
    }
    s.pr.as_object_mut().unwrap().remove("mergeable");
    assert!(!s.eligible());
}
