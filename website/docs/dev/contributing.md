# Contributing to fraktor-rs

English | [日本語](contributing.ja.md)

## Before you start

Find the issue for your change. If none exists, use the templates in the [GitHub workflow guide](https://github.com/fraktor-io/fraktor-rs/blob/main/docs/guides/github-workflow.md) to open one. If the work spans several features, use the [scoping checklist](https://github.com/fraktor-io/fraktor-rs/blob/main/docs/guides/porting-and-design.md) to split it into changes you can verify independently.

## Clean-room and licensing policy

Base your port on Apache Pekko v2.0.0 public behavior and specifications. Never consult OpenJDK or GPL-family implementations. Check the [permitted sources and licenses](https://github.com/fraktor-io/fraktor-rs/blob/main/docs/guides/porting-and-design.md) before consulting other references or adding dependencies.

## Architecture and coding standards

Find your crate in the [architecture overview](../common/architecture.md). Follow the [Rust coding rules](https://github.com/fraktor-io/fraktor-rs/blob/main/docs/guides/coding-rules.md) for module layout, dependency direction, and test placement.

## Commits and pull requests

Run the [checks for your change](testing-and-verification.md). Write your commit in English using Conventional Commits. Open a draft PR in English. Use `Closes #N` for a completed issue or `Part of #N` for partial work.

## Handling code reviews

Verify each finding. If you change the code, test and push the fix before replying. Follow the [review instructions](https://github.com/fraktor-io/fraktor-rs/blob/main/docs/guides/github-workflow.md) for the reply format and when to resolve the thread, including cases that need only an explanation.

## Related guides

- [Development setup](development-setup.md)
- [Testing and verification](testing-and-verification.md)
- [Documentation policy](documentation-policy.md)
