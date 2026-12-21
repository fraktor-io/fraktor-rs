// SPDX-License-Identifier: Apache-2.0

use serde_json::Value;

use super::Check;

// GraphQL markPullRequestReadyForReview answers FORBIDDEN unless the App token also carries contents: write.
const APP_TOKENS: &[(&str, &[&str])] =
  &[("draft-ready.yml", &["contents", "pull-requests"]), ("ci-success.yml", &["statuses"])];

pub(super) fn app_token(name: &str, doc: &Value) -> Check {
  let Some((_, scopes)) = APP_TOKENS.iter().find(|(file, _)| *file == name) else { return Ok(()) };
  let steps = doc["jobs"].as_object().into_iter().flat_map(|jobs| jobs.values());
  let steps: Vec<_> = steps
    .flat_map(|job| job["steps"].as_array().into_iter().flatten())
    .filter(|step| step["uses"].as_str().is_some_and(|uses| uses.starts_with("actions/create-github-app-token@")))
    .collect();
  if steps.is_empty() {
    return Err("missing app token step".into());
  }
  let mut checked_write = false;
  for step in steps {
    if name == "draft-ready.yml" && step["id"].as_str() == Some("runners-app") {
      let with = step["with"].as_object().ok_or("runners-app token missing with")?;
      if with.get("permission-administration").and_then(Value::as_str) != Some("read") {
        return Err("runners-app token lacks administration: read".into());
      }
      if with.iter().any(|(k, v)| k.starts_with("permission-") && v.as_str() != Some("read")) {
        return Err("runners-app token must be read-only".into());
      }
      continue;
    }
    checked_write = true;
    for scope in *scopes {
      if step["with"][format!("permission-{scope}")] != "write" {
        return Err(format!("app token lacks {scope}: write").into());
      }
    }
  }
  if !checked_write {
    return Err("missing app token step".into());
  }
  Ok(())
}
