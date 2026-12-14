# `docs/decisions` — Design Decision Records

English | [日本語](README.ja.md)

This directory stores design decisions tracked through their lifecycle (`draft` -> `accepted` / `rejected`).

## Rules

- Proposals from external models or agents (including Fable) land here first as **draft** proposals. Merely recording a proposal does not make it a design decision.
- Only user-approved proposals become active design decisions. Update their status to `accepted` with the approval date and supporting factual basis.
- Never delete rejected proposals. Mark their status as `rejected` with a one-line rationale so future discussions know the option was already evaluated.
- Keep the factual layer (`docs/baseline/`) separate from the decision layer (this directory). Facts belong in the ledger; this directory records only decisions made on top of those facts.

## Document Index

| File | Status | Scope |
|:---|:---|:---|
| [pekko-semantics-first.md](pekko-semantics-first.md) ([日本語](pekko-semantics-first.ja.md)) | Accepted | Foundational rule prioritizing Pekko v2.0.0 semantics over speed or convenience |
| [scala-java-to-rust-correspondence.md](scala-java-to-rust-correspondence.md) ([日本語](scala-java-to-rust-correspondence.ja.md)) | Accepted | Documented precedents for mapping Scala/Java types, exceptions, and `null` to Rust |
| [crate-structure-comparison.md](crate-structure-comparison.md) ([日本語](crate-structure-comparison.ja.md)) | Accepted | Crate layout and Port & Adaptor boundary comparison and decision (migrated to Stage 2 crate split in #931) |
| [ownership-model-arc-overhead.md](ownership-model-arc-overhead.md) | Accepted | Ownership model (single ownership + handle types) and shard-boundary policy |
| [fable-graph-model-proposal.md](fable-graph-model-proposal.md) ([日本語](fable-graph-model-proposal.ja.md)) | Accepted | Approved test-class-granularity graph model for nodes, edges, goals, and rollups |
| [takt-workflow-design.md](takt-workflow-design.md) | Accepted | TAKT workflow and facet architecture design |
| [spark-operation-rules.md](spark-operation-rules.md) ([日本語](spark-operation-rules.ja.md)) | Accepted | DGX Spark operational rules |
| [ledger-schema-draft.md](ledger-schema-draft.md) | Draft | Draft schema for the repository ledger (`ledger/nodes.yaml`); node granularity, IDs, kinds, and per-case exclusions are approved while field names and layout remain draft |
