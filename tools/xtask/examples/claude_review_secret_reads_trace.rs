// SPDX-License-Identifier: Apache-2.0
#[path = "support/claude_review.rs"]
mod claude_review;

use serde_json::json;

fn main() {
  claude_review::fixture("claude_review_secret_reads", 10, |s| json!({"row": s["current"], "accepted": s["accepted"]}));
}
