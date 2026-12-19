# Release Policy

English | [日本語](releasing.ja.md)

This guide describes how `fraktor-rs` versions, tags, and publishes product releases. No product release has been made yet; the only GitHub release in this repository is a tool mirror (see [Tool mirrors](#tool-mirrors)).

## Versioning

- Versions follow [Semantic Versioning](https://semver.org/) (`MAJOR.MINOR.PATCH`). While the major version is `0` (before `1.0`), a minor release may include breaking API changes.
- Each product release is tagged `vX.Y.Z` on `main`. Product release tags do not use a pre-release suffix.

## Release notes

Each product release has a GitHub Release. Its notes must:

- summarize the user-visible changes and the upgrade impact, including any breaking changes;
- list every fixed vulnerability with its GHSA or CVE ID;
- not be a raw `git log`.

Report new vulnerabilities through the [security policy](../../SECURITY.md) instead of public issues or pull requests.

## Tool mirrors

Releases whose tag starts with `aeneas-mirror-` (for example `aeneas-mirror-nightly-2026.12.04-bdd300b`) are pre-releases that mirror tools used by CI. They are not product releases.

## Current status

No product release has been made yet. Until the first release, the crates remain unpublished from crates.io and the policy above applies to the first and subsequent releases.
