// SPDX-License-Identifier: Apache-2.0
#[path = "support/claude_review.rs"]
mod claude_review;

use serde_json::json;

fn main() {
  claude_review::fixture("claude_review_diagnosis", 20, |s| {
    json!({
      "row": s["current"], "reviewed": s["reviewed"], "retry": s["retry"],
      "comments": s["comments"], "marked": s["marked"],
      "checks": s["checks"],
      "diagnosis": s["diagnosis"],
      "reportedError": s["reportedError"], "failure": s["failure"]
    })
  });
}
