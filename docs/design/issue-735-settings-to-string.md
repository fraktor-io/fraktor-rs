# #735: System settings stringification and `ActorSystemSpec` case 20

English | [日本語](./issue-735-settings-to-string.ja.md)

Parent: #201. Upstream is Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`).

## Upstream behavior

- `ActorSystem.settings` (`ActorSystem.scala:541`) returns `Settings` (`:387-493`), holding the name, `ActorSystemSetup`, and HOCON `config`.
- `Settings.toString` (`:491`) calls `config.renderWithRedactions()` (`Helpers.scala:190-194`), rendering the config without environment variable values and replacing every occurrence of `System.getProperty("user.name")` with `<username>`.
- `logConfiguration()` (`:937`) calls `log.info(settings.toString)`. The log source is `getClass.getName + "(" + name + ")"` (`:992-993`).
- Case 20 (`ActorSystemSpec.scala:412-428`) adds `pekko.test.java.property.home = "${user.home}"` to the config and checks that `settings.toString` contains `<username>` and omits the username and home path.

## Mapping

Fraktor does not implement HOCON (`docs/decisions/scala-java-to-rust-correspondence.md`). Typed setups correspond to configuration.

| Upstream | fraktor |
|:---|:---|
| `ActorSystem.Settings` | `kernel::actor_system::Settings` (holds name and `ActorSystemSetup`) |
| `system.settings` | `ActorSystem::settings()` |
| `Settings.name`, `Settings.setup` | `Settings::name()`, `Settings::setup()` |
| `config.root.render(...)` | String combining the name and each setup's `Debug` output; `Setup` therefore has `Debug` as a supertrait |
| `Settings.toString` | `Display` on `Settings`, replacing occurrences of the username with `<username>`. `Debug` emits the same redacted string so a derived `Debug` cannot leak the username or raw setups |
| `System.getProperty("user.name")` | `ShardBoundary::user_name()`. Because the kernel is `no_std`, the boundary supplies the username. `std` boundaries (`fraktor_actor::adaptor::ChannelBoundary` and the tokio boundary) return `fraktor_actor_adaptor_std::user_name()`, resolving it from the OS using the same rules as JVM `user.name` (#1619): on Unix, the passwd entry name for the real UID or `?` if absent, ignoring `USER` and `LOGNAME` (verified by running the JVM with `env -u USER -u LOGNAME` and `USER=bogus`); on Windows, non-empty `USERNAME`, then `GetUserNameW`, then `unknown`. Skip replacement when the boundary returns `None` or an empty string (replacing empty strings would insert the marker between every character) |
| `logConfiguration()` | `ActorSystem::log_configuration()`. Emits an `Info` event to the system event stream with source `org.apache.pekko.actor.ActorSystemImpl(<name>)` and class `0` |
| `pekko.test.java.property.home` in case 20 | Test setup `JavaPropertyHome` holding a home path that appears in the rendered string via `Debug` |
| `user.name`, `user.home` in case 20 | Test boundary `NamedUserBoundary` delegating to `ChannelBoundary` and overriding `user_name()` to return `pekko-spec-user`, with home `<home>/pekko-spec-user`. The test does not rely on runner environment variables (self-hosted merge queue runners have neither `USER` nor `LOGNAME`) |

## Not ported

- `pekko.log-config-on-start` (`:1105`): no corresponding config option; callers invoke `log_configuration()` explicitly.
- Suppressing environment variable values (`setShowEnvVariableValues(false)`): upstream hides values substituted via HOCON `${?ENV}`. Fraktor does not expand environment variables in config, so there is no equivalent. Values that callers read from environment variables and put into a setup (such as `JavaPropertyHome` in case 20) render via `Debug`, and only the username is redacted, matching upstream.
- HOCON formatting details (key order and quoting): setups iterate in `TypeId` order, which is not stable across builds. Case 20 does not assert ordering.

## Tests

- Case 20: `does_not_include_username_in_to_string` in `crates/fraktor-actor/tests/actor_system_spec.rs`. Listed under `tests_not_counted` `deferred` in the ledger like other ported cases under partial-inheritance rules.
- Negative control: returning `None` from the test boundary's `user_name()` fails case 20 with `"the settings name the user"` (verified locally, not committed).
- OS username resolution in the `std` boundary is verified separately by `crates/fraktor-actor/tests/settings_user_name_redaction_test.rs` (#1619), spawning child processes with `USER` and `LOGNAME` unset or overridden and checking that `id -un` is redacted while env var names are not (Unix only).
- Kernel unit tests: `settings_test.rs` (formatting name and setups, redacting username, no-op on empty username) and `log_configuration_publishes_the_settings_at_info_with_the_system_source` in `actor_system_value_test.rs`.
- MBT: not applicable. Stateless string formatting and replacement involves no state transitions, ordering, locking, or re-entry (category C in #877).
