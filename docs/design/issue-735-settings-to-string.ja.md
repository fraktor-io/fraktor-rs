# #735 系の設定の文字列化と ActorSystemSpec のケース 20

[English](./issue-735-settings-to-string.md) | 日本語

親：#201。原典は Pekko v2.0.0（`9fbd2283b1cf701c90a1223bf621942c191db61f`）。

## 原典のふるまい

- `ActorSystem.settings`（`ActorSystem.scala:541`）は `Settings`（`:387-493`）を返す。`Settings` は名前、`ActorSystemSetup`、HOCON の `config` を持つ
- `Settings.toString`（`:491`）は `config.renderWithRedactions()`（`Helpers.scala:190-194`）である。設定を環境変数の値を出さずに描き、`System.getProperty("user.name")` の現れをすべて `<username>` に置き換える
- `logConfiguration()`（`:937`）は `log.info(settings.toString)`。`log` の出どころは `getClass.getName + "(" + name + ")"`（`:992-993`）
- ケース 20（`ActorSystemSpec.scala:412-428`）は、設定に `pekko.test.java.property.home = "${user.home}"` を足した系で、`settings.toString` が利用者の名前とホームを含まず、`<username>` を含むことを確かめる

## 写し方

fraktor は HOCON の設定体系を作らない（`docs/decisions/scala-java-to-rust-correspondence.md`）。型付きの setup が設定にあたる。

| 原典 | fraktor |
|:---|:---|
| `ActorSystem.Settings` | `kernel::actor_system::Settings`（名前と `ActorSystemSetup` を持つ） |
| `system.settings` | `ActorSystem::settings()` |
| `Settings.name`、`Settings.setup` | `Settings::name()`、`Settings::setup()` |
| `config.root.render(...)` | 名前と、setup のそれぞれの `Debug` を並べた文字列。そのため `Setup` は `Debug` を上位の trait に持つ |
| `Settings.toString` | `Settings` の `Display`。描いた文字列の中の利用者の名前を `<username>` に置き換える。`Debug` も同じ伏せた文字列を出す（導出の `Debug` だと利用者の名前と setup がそのまま出るため） |
| `System.getProperty("user.name")` | `ShardBoundary::user_name()`。kernel は `no_std` なので、利用者の名前は境界が渡す。std の境界（`fraktor_actor::adaptor::ChannelBoundary` と tokio の境界）は `fraktor_actor_adaptor_std::user_name()` を返す。名前は JVM の `user.name` と同じ決め方で OS から取る（#1619）：Unix は実の利用者 id の passwd の項目の名前で、項目が無ければ `?`。`USER`・`LOGNAME` は読まない（`env -u USER -u LOGNAME` と `USER=bogus` で JVM を走らせて確かめた）。Windows は空でない `USERNAME`、次に `GetUserNameW`、だめなら `unknown`。境界が名前を持たないとき、または名前が空のときは置き換えない（空の名前で置き換えると、全部の文字の間に印が入る） |
| `logConfiguration()` | `ActorSystem::log_configuration()`。出どころ `org.apache.pekko.actor.ActorSystemImpl(<名前>)`、class 0 の `Info` を系の event stream に出す |
| ケース 20 の `pekko.test.java.property.home` | 試験の中の setup `JavaPropertyHome`。ホームのパスを持ち、`Debug` で設定の文字列に現れる |
| ケース 20 の `user.name`、`user.home` | 試験の中の境界 `NamedUserBoundary`。`ChannelBoundary` に委ね、`user_name()` だけ決めた名前 `pekko-spec-user` を返す。ホームは `<home>/pekko-spec-user`。試験は走らせる機械の環境変数に頼らない（merge queue の自前のランナーには `USER` も `LOGNAME` も無い） |

## 写さないもの

- `pekko.log-config-on-start`（`:1105`）：対応する設定の項目が無い。`log_configuration()` は利用者が呼ぶ
- 環境変数の値を描かないこと（`setShowEnvVariableValues(false)`）：原典が隠すのは、HOCON の `${?ENV}` の置き換えで設定に入った環境変数の値である。fraktor の設定は環境変数を自動では置き換えないので、この置き換えに当たるものは無い。利用者が環境変数から読んで setup に入れた値（ケース 20 の `JavaPropertyHome` のホームなど）は、その setup の `Debug` のとおりに描かれる。伏せるのは利用者の名前だけで、原典と同じである
- HOCON の描き方そのもの（鍵の並び、引用の規則）：setup の並びは `TypeId` の順で、ビルドをまたいで安定しない。ケース 20 は並びを見ない

## 試験

- ケース 20：`crates/fraktor-actor/tests/actor_system_spec.rs` の `does_not_include_username_in_to_string`。台帳では、ほかの移植済みのケースと同じく `tests_not_counted` の `deferred` に載せる（部分引き継ぎ規則）
- 負の対照：試験の境界の `user_name()` を `None` にすると、ケース 20 は「the settings name the user」で落ちる（手元で確かめた。コミットしない）
- std の境界が OS から名前を取ることは、ケース 20 ではなく `crates/fraktor-actor/tests/settings_user_name_redaction_test.rs` が確かめる（#1619）。`USER`・`LOGNAME` を外した子のプロセスと、両方に別の名前を入れた子のプロセスで、`id -un` の名前が伏せられ、環境変数の名前は伏せられないことを見る（Unix のみ）
- kernel の単体試験：`settings_test.rs`（名前と setup を描く、名前を置き換える、空の名前は何も置き換えない）、`actor_system_value_test.rs` の `log_configuration_publishes_the_settings_at_info_with_the_system_source`
- MBT：対象外。状態を持たない文字列の描き方と置き換えで、状態の遷移・順序・ロック・再入に関わらない（#877 の C 区分）
