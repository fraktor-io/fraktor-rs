// SPDX-License-Identifier: Apache-2.0
use serde_json::Value;
use std::collections::BTreeMap;

pub type Nodes = BTreeMap<String, Value>;

#[derive(Debug, PartialEq)]
pub struct Snapshot {
    pub pr: Value,
    pub labels: Nodes,
    pub checks: Nodes,
}

const REQUIRED: &[(&str, &str)] = &[
    ("Fraktor CI Gate", "Main PR CI"),
    ("Quint Verify Gate", "Quint Verify"),
    ("Lean Verify Gate", "Lean Verify"),
    ("Docs CI Gate", "Docs CI"),
    ("Bug PR MBT evidence", "Bug PR MBT"),
    ("Run CI / pr-ci-jobs", "Main PR CI"),
    ("Detect Lean Changes", "Lean Verify"),
    ("Detect Quint Changes", "Quint Verify"),
    ("Detect doc changes", "Docs CI"),
];

fn success(check: &Value, workflow: &str) -> bool {
    let suite = &check["checkSuite"];
    check["__typename"] == "CheckRun"
        && check["status"] == "COMPLETED"
        && check["conclusion"] == "SUCCESS"
        && suite["app"]["slug"] == "github-actions"
        && suite["workflowRun"]["event"] == "pull_request"
        && suite["workflowRun"]["workflow"]["name"] == workflow
}

fn optional_skip(name: &str) -> bool {
    matches!(
        name,
        "Trivy"
            | "cargo-audit"
            | "CodSpeed benchmarks"
            | "select"
            | "CodeQL"
            | "Analyze"
            | "Analyze (rust)"
            | "Analyze (python)"
            | "Analyze (actions)"
            | "Analyze (javascript-typescript)"
            | "Analyze (${{ matrix.language }})"
            | "Run CI / check"
            | "Run CI / no-std-reentry"
            | "Run CI / execution-host-link-check"
            | "Run CI / kernel-no-std"
            | "Run CI / embedded-link-check"
            | "Run CI / quint-parts"
            | "Run CI / condition-one-coverage"
            | "Run CI / fsm-timer-scan-coverage"
            | "Run CI / ignored-tests"
            | "Run CI / bug-pr-mbt"
            | "Run CI / cargo-mutants (CounterMatrix)"
            | "Run CI / quint (${{ matrix.label }})"
            | "Lean proofs"
            | "Docs public hygiene"
            | "Website check"
            | "Doc semantic verify"
            | "Quint Verify (Full, changed specs)"
            | "Quint Full specs"
            | "Quint Verify (Full)"
            | "Quint Verify time margin"
            | "Quint Verify (PR, shard ${{ matrix.shard }}/7)"
    )
}

fn age(c: &Value) -> (u64, &str, &str) {
    (
        c["databaseId"].as_u64().unwrap_or_default(),
        c["startedAt"]
            .as_str()
            .or_else(|| c["completedAt"].as_str())
            .unwrap_or_default(),
        c["checkSuite"]["createdAt"].as_str().unwrap_or_default(),
    )
}

fn all_green(checks: &Nodes) -> bool {
    let mut groups: BTreeMap<&str, Vec<&Value>> = BTreeMap::new();
    for c in checks.values() {
        match c["__typename"].as_str() {
            Some("StatusContext") if c["state"] == "SUCCESS" => continue,
            Some("CheckRun") => (),
            _ => return false,
        }
        let Some(name) = c["name"].as_str().filter(|n| !n.is_empty()) else {
            return false;
        };
        groups.entry(name).or_default().push(c);
    }
    for runs in groups.values_mut() {
        let Some(newest) = runs.iter().copied().map(age).max() else {
            return false;
        };
        runs.retain(|c| age(c) == newest);
        if runs
            .iter()
            .any(|c| c["status"] != "COMPLETED" || c["conclusion"] != runs[0]["conclusion"])
        {
            return false;
        }
    }
    let passed = |name: &str, workflow: &str| {
        groups
            .get(name)
            .is_some_and(|runs| runs.iter().all(|c| success(c, workflow)))
    };
    let docs = passed("Run CI / docs-check", "Main PR CI");
    let code_jobs = [
        "Run CI / fast-gates",
        "Run CI / windows",
        "Run CI / id-allocator",
    ];
    let code = code_jobs.iter().all(|name| passed(name, "Main PR CI"));
    REQUIRED
        .iter()
        .all(|(name, workflow)| passed(name, workflow))
        && (docs || code)
        && groups
            .iter()
            .all(|(name, runs)| match runs[0]["conclusion"].as_str() {
                Some("SUCCESS" | "NEUTRAL") => true,
                Some("SKIPPED") => {
                    optional_skip(name)
                        || (docs && code_jobs.contains(name))
                        || (code && *name == "Run CI / docs-check")
                }
                _ => false,
            })
}

impl Snapshot {
    pub fn eligible(&self) -> bool {
        let p = &self.pr;
        p["state"] == "OPEN"
            && p["mergeable"] == "MERGEABLE"
            && p["isDraft"] == true
            && p["baseRefName"] == "main"
            && p["headRepository"]["nameWithOwner"] == "fraktor-io/fraktor-rs"
            && p["headRefOid"].as_str().is_some_and(|s| !s.is_empty())
            && p["headRefOid"] == p["commits"]["nodes"][0]["commit"]["oid"]
            && p["timelineItems"]["nodes"]
                .as_array()
                .is_some_and(Vec::is_empty)
            && self.labels.values().all(|l| {
                l["name"]
                    .as_str()
                    .is_some_and(|n| !n.eq_ignore_ascii_case("merge-hold"))
            })
            && all_green(&self.checks)
    }
}

#[derive(Debug, PartialEq)]
pub enum Failure {
    Skip,
    Stop,
}

pub fn reconcile(
    ids: impl IntoIterator<Item = String>,
    act: bool,
    mut read: impl FnMut(&str) -> Result<Snapshot, Failure>,
    mut promote: impl FnMut(&str) -> Result<(), Failure>,
) -> Result<(), Failure> {
    for id in ids {
        let candidate = read(&id).and_then(|first| {
            if !first.eligible() {
                return Ok(false);
            }
            Ok(first == read(&id)?)
        });
        match candidate {
            Err(Failure::Stop) => return Err(Failure::Stop),
            Err(Failure::Skip) => eprintln!("{id} skipped after incomplete read"),
            Ok(false) => println!("{id} ineligible or changed"),
            Ok(true) if !act => println!("{id} would promote"),
            Ok(true) => {
                promote(&id).map_err(|_| Failure::Stop)?;
                println!("{id} promoted");
            }
        }
    }
    Ok(())
}
