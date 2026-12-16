// SPDX-License-Identifier: Apache-2.0
use draft_ready::Failure::{Skip, Stop};
use draft_ready::{reconcile, Failure, Nodes, Snapshot};
use serde_json::Value;
use std::{collections::HashSet, env, process::Command};

const LIST: &str = r#"query($cursor:String){
  repository(owner:"fraktor-io", name:"fraktor-rs"){
    pullRequests(first:100,after:$cursor,states:OPEN,baseRefName:"main"){
      totalCount pageInfo{hasNextPage endCursor} nodes{id number isDraft}
    }
  }
}"#;

const READ: &str = r#"query($id:ID!, $labels:String, $checks:String){
  node(id:$id){... on PullRequest{
    id number state mergeable isDraft baseRefName headRefOid headRepository{nameWithOwner}
    timelineItems(first:1,itemTypes:[CONVERT_TO_DRAFT_EVENT]){nodes{__typename}}
    labels(first:100,after:$labels){totalCount pageInfo{hasNextPage endCursor} nodes{id name}}
    commits(last:1){nodes{commit{oid statusCheckRollup{
      contexts(first:100,after:$checks){totalCount pageInfo{hasNextPage endCursor} nodes{
        __typename
        ... on CheckRun{id name status conclusion databaseId startedAt completedAt checkSuite{createdAt app{slug} workflowRun{event workflow{name}}}}
        ... on StatusContext{id context state createdAt}
      }}
    }}}}
  }}
}"#;

const READY: &str = r#"mutation($id:ID!){
  markPullRequestReadyForReview(input:{pullRequestId:$id}){pullRequest{id isDraft}}
}"#;

struct Credentials {
    read: String,
    write: Option<String>,
}

impl Credentials {
    fn new(act: bool, read: String, write: Option<String>) -> Result<Self, Failure> {
        let write = write.filter(|token| act && !token.trim().is_empty());
        if read.trim().is_empty() || (act && write.is_none()) {
            return Err(Stop);
        }
        Ok(Self { read, write })
    }

    fn command(&self, query: &str) -> Result<Command, Failure> {
        let token = match query {
            LIST | READ => &self.read,
            READY => self.write.as_ref().ok_or(Stop)?,
            _ => return Err(Stop),
        };
        let mut cmd = Command::new("timeout");
        cmd.env_remove("DRAFT_READY_READ_TOKEN")
            .env_remove("DRAFT_READY_WRITE_TOKEN")
            .env("GH_TOKEN", token);
        cmd.args([
            "30s",
            "gh",
            "api",
            "graphql",
            "-f",
            &format!("query={query}"),
        ]);
        Ok(cmd)
    }
}

fn graphql(
    auth: &Credentials,
    query: &str,
    vars: &[(&str, Option<&str>)],
) -> Result<Value, Failure> {
    let mut cmd = auth.command(query)?;
    for (key, value) in vars {
        if let Some(v) = value {
            cmd.args(["-f", &format!("{key}={v}")]);
        }
    }
    let out = cmd.output().map_err(|_| Stop)?;
    let error = String::from_utf8_lossy(&out.stderr);
    if [
        "HTTP 401",
        "HTTP 403",
        "HTTP 429",
        "Resource not accessible",
        "rate limit",
    ]
    .iter()
    .any(|s| error.contains(s))
    {
        return Err(Stop);
    }
    let body: Value = serde_json::from_slice(&out.stdout).map_err(|_| Skip)?;
    if body["errors"].as_array().is_some_and(|errors| {
        errors.iter().any(|e| {
            matches!(
                e["type"].as_str(),
                Some("FORBIDDEN" | "UNAUTHORIZED" | "RATE_LIMITED")
            ) || matches!(
                e["extensions"]["code"].as_str(),
                Some(
                    "undefinedField"
                        | "argumentLiteralsIncompatible"
                        | "FORBIDDEN"
                        | "UNAUTHENTICATED"
                )
            )
        })
    }) {
        return Err(Stop);
    }
    if !out.status.success() || body.get("errors").is_some() || !body["data"].is_object() {
        return Err(Skip);
    }
    Ok(body["data"].clone())
}

#[derive(Default)]
struct Pages {
    nodes: Nodes,
    first: Option<Value>,
    cursors: HashSet<String>,
    next: Option<String>,
}

impl Pages {
    fn append(&mut self, page: &Value) -> Result<(), Failure> {
        let total = page["totalCount"].as_u64().ok_or(Skip)?;
        let batch = page["nodes"].as_array().ok_or(Skip)?;
        if let Some(first) = &self.first {
            if self.next.is_none() {
                return if first == page { Ok(()) } else { Err(Skip) };
            }
            if first["totalCount"] != total {
                return Err(Skip);
            }
        } else {
            self.first = Some(page.clone());
        }
        if batch.is_empty() && total > 0 {
            return Err(Skip);
        }
        for node in batch {
            let id = node["id"].as_str().filter(|s| !s.is_empty()).ok_or(Skip)?;
            if self.nodes.insert(id.into(), node.clone()).is_some() {
                return Err(Skip);
            }
        }
        let info = &page["pageInfo"];
        let more = info["hasNextPage"].as_bool().ok_or(Skip)?;
        let count = self.nodes.len() as u64;
        if count > total || more != (count < total) {
            return Err(Skip);
        }
        self.next = None;
        if more {
            let cursor = info["endCursor"]
                .as_str()
                .filter(|s| !s.is_empty())
                .ok_or(Skip)?;
            if !self.cursors.insert(cursor.into()) {
                return Err(Skip);
            }
            self.next = Some(cursor.into());
        }
        Ok(())
    }
}

fn read(auth: &Credentials, id: &str) -> Result<Snapshot, Failure> {
    let mut labels = Pages::default();
    let mut checks = Pages::default();
    let mut previous = None;
    loop {
        let mut pr = graphql(
            auth,
            READ,
            &[
                ("id", Some(id)),
                ("labels", labels.next.as_deref()),
                ("checks", checks.next.as_deref()),
            ],
        )?["node"]
            .take();
        if pr["id"] != id {
            return Err(Skip);
        }
        let names = pr["labels"].take();
        let contexts = pr
            .pointer_mut("/commits/nodes/0/commit/statusCheckRollup/contexts")
            .ok_or(Skip)?
            .take();
        if previous.as_ref().is_some_and(|p| p != &pr) {
            return Err(Skip);
        }
        labels.append(&names)?;
        checks.append(&contexts)?;
        if labels.next.is_none() && checks.next.is_none() {
            return Ok(Snapshot {
                pr,
                labels: labels.nodes,
                checks: checks.nodes,
            });
        }
        previous = Some(pr);
    }
}

fn promote(auth: &Credentials, id: &str) -> Result<(), Failure> {
    let data = graphql(auth, READY, &[("id", Some(id))])?;
    let result = &data["markPullRequestReadyForReview"]["pullRequest"];
    if result["id"] != id || result["isDraft"] != false {
        return Err(Stop);
    }
    Ok(())
}

fn main() -> Result<(), Failure> {
    let auth = Credentials::new(
        env::var("AUTO_READY_MODE").as_deref() == Ok("act"),
        env::var("DRAFT_READY_READ_TOKEN").map_err(|_| Stop)?,
        env::var("DRAFT_READY_WRITE_TOKEN").ok(),
    )?;
    let mut prs = Pages::default();
    loop {
        let data = graphql(&auth, LIST, &[("cursor", prs.next.as_deref())])?;
        prs.append(&data["repository"]["pullRequests"])?;
        if prs.next.is_none() {
            break;
        }
    }
    let drafts = prs.nodes.into_iter().filter_map(|(id, p)| {
        if p["isDraft"] != true {
            return None;
        }
        println!("#{} {id}", p["number"]);
        Some(id)
    });
    reconcile(
        drafts,
        auth.write.is_some(),
        |id| read(&auth, id),
        |id| promote(&auth, id),
    )
}

#[cfg(test)]
#[path = "pages_test.rs"]
mod tests;
