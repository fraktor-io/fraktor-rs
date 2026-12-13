# SPDX-License-Identifier: Apache-2.0
"""GraphQL queries used by review_ci_sync.py."""

PR_STATE_QUERY = """
query($owner: String!, $name: String!, $number: Int!, $cursor: String) {
  repository(owner: $owner, name: $name) {
    pullRequest(number: $number) {
      state
      headRefOid
      isInMergeQueue
      reviewThreads(first: 100, after: $cursor) {
        pageInfo { hasNextPage endCursor }
        nodes { isResolved }
      }
    }
  }
}
"""

OPEN_PRS_QUERY = """
query($owner: String!, $name: String!, $base: String!, $cursor: String) {
  repository(owner: $owner, name: $name) {
    pullRequests(states: [OPEN], baseRefName: $base, first: 100, after: $cursor) {
      pageInfo { hasNextPage endCursor }
      nodes {
        number
        isInMergeQueue
        reviewThreads(first: 100) {
          totalCount
          nodes { isResolved }
        }
        commits(last: 1) {
          nodes {
            commit {
              statusCheckRollup { state }
              status { context(name: "Check unresolved comments") { state description } }
            }
          }
        }
      }
    }
  }
}
"""
