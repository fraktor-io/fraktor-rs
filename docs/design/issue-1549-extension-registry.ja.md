# 拡張レジストリの検証（#1549・#2532）

[English](./issue-1549-extension-registry.md) | 日本語

Pekko v2.0.0 では、同じ拡張 ID の登録が重なっても、生成を始めるのは 1 呼び出しだけである。後続の登録と照会は、公開されたインスタンスまたはキャッシュされた例外を受け取る。起動時はライブラリ列を先に処理する。解決できた ID の生成が失敗すると、後続の ID を処理せずに終了を始め、初期化の例外を返す。[ActorSystem.scala:1090–1112](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala#L1090-L1112)・[1199–1290](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala#L1199-L1290)・[ExtensionSpec.scala:71–162](https://github.com/apache/pekko/blob/v2.0.0/actor-tests/src/test/scala/org/apache/pekko/actor/ExtensionSpec.scala#L71-L162)

## Quint と Rust の対応

`extension_registry.qnt` の 16 本の run を `fraktor-actor-kernel` の `extension_registry_mbt_test` で再生する。モデルは遅延登録を 1 ID・2 呼び出し、起動を 4 ID・2 列に絞る。生成結果には試行番号を持たせ、値が等しくても生成をやり直せば検出する。リンク時登録は、原典の `reference.conf` の申し出として扱う。

| Quint の遷移 | Rust の操作と観測 |
|---|---|
| `init`、`open` | 起動前の状態を用意し、`ActorSystem::with_setup` で遅延登録用システムを起動する。 |
| `begin`、`queue` | 作成を始めたスレッドがファクトリで合図を待つ。次の呼び出しも実際の登録口に入り、ホストの待機通知か、公開 API の戻り値を記録する。 |
| `complete`、`unwind`、`resolve` | ファクトリに値を返すか巻き戻るよう指示し、公開 API の戻り値と待ち手への通知を照合する。成功時は `Arc::ptr_eq` で同一性も確かめる。 |
| `expire` | 待ち手が `ExtensionCreationTimedOut` を受け取る。ファクトリはその後に同じ ID の成功値を公開できる。 |
| `call` | `register_extension_with`、`extension`、`has_extension` を呼ぶ。成功、未登録、作成中、初期化失敗を区別する。 |
| `boot`、`bootLinked` | トレースの 2 列を `ExtensionStartup` に渡す。`bootLinked` は `library_extension!` の登録を 2 件持つバイナリで `ActorSystem::new` を呼ぶ。生成回数と順序を記録する。 |
| `observeStartup` | ファクトリが起動中に取得した `when_terminated()` を読み、起動の戻り値と終了結果を照合する。 |

実装は登録と起動列をそれぞれのモジュールで扱う。[actor_system_extensions.rs](../../crates/fraktor-actor-kernel/src/kernel/actor/actor_system/actor_system_extensions.rs)、[extension_startup.rs](../../crates/fraktor-actor-kernel/src/kernel/actor/extension/extension_startup.rs)、[library_extension.rs](../../crates/fraktor-actor-kernel/src/kernel/actor/extension/library_extension.rs)

## 負の対照

| 変異 | Rust MBT が最初に検出する差 |
|---|---|
| 初期化を重ねる | `resolve` で生成回数が 1 回から 2 回に増える。 |
| キャッシュ済みの失敗を再試行する | 再登録で生成回数とエラーの試行番号が 1 から 2 に変わる。 |
| 起動時の重複を生成する | 重複を含む `boot` で生成の履歴が `[1, 3, 4]` から `[1, 1, 3, 1, 4]` に変わる。 |
| 起動に失敗しても終了しない | ライブラリ列と明示登録の列の両方で、失敗を返す `boot` から終了の通知が消える。 |
| 匿名の登録を拒む | `queue` で、待つはずの呼び出しが `ExtensionInProgress` を返す。 |
| 巻き戻り後も作成中のまま | `unwind` で、保持済みの失敗が作成中の状態に変わる。 |
| 巻き戻りで通知を省く | `unwind` で、通知を受けるはずの呼び出しが待ったままになる。 |

`python3 scripts/extension_registry_mutants.py quint` は Apalache で正仕様を 8 手（`full_max_steps`）、各変異を 8 手（`max_steps`）まで検査する。

`scripts/quint_run_fixtures.py extension_registry` が正負の ITF トレースを再生成する。負のトレースは、最初に違う遷移と観測値が表のとおりだった場合に棄却したと判定する。

PBT は固定シードで遅延登録と起動を 200 試行ずつ検査する。失敗用のファクトリは初回だけ `Err` を返す。再試行が起きると生成回数が増え、誤って成功する実装も検出できる。`heavy-queue run -- env FRAKTOR_TEST_TIME_FACTOR=2.0 python3 scripts/extension_registry_mutants.py rust` は Git インデックスを一時ディレクトリにコピーし、キャッシュの無効化と終了の省略を本番コードへ適用して同じ PBT を再実行する。変異はコピーの中でだけコンパイルされる。

## 原典と Rust の差

- Pekko の classic は `CreationTimeout` まで待ち、既定値は 20 秒。typed は期限を設けず、classic と別の表に登録する。Rust の classic 弱参照登録（`register_extension_with`）は classic の期限に合わせ、`ActorSystemSetup` に `ExtensionCreationTimeout` を渡すと上書きでき、待機シグナルを提供しないホストでは `ExtensionInProgress` を返す。一方、typed の弱参照経路は、両方の実行文脈が識別できホストがブロック待機できる場合には期限を設けず（再入の恐れがある場合、どちらかの文脈が匿名の場合、またはホストが期限なし待機できない場合は作成中エラーを返す）。[ActorSystem.scala:1208–1248](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala#L1208-L1248)、[reference.conf:127](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/resources/reference.conf#L127)、[ExtensionsImpl.scala:37,88–137](https://github.com/apache/pekko/blob/v2.0.0/actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ExtensionsImpl.scala#L88-L137)
- Rust では、別の実行文脈からの並行要求は classic・弱参照のいずれの作成中でも `CreationTimeout` まで待機し（typed 要求は両方の実行文脈が識別でき異なるときに完了まで待機）、作成済みインスタンスまたは保持済みの失敗を返す（#152）。呼び手が作成側と同じ実行文脈だと確認できた場合（または classic 同士で両方が匿名の場合）は、待たずに `ExtensionInProgress`（または ID が指定した `fail_on_creation_access` エラー）を返す。弱参照同士で両方の実行文脈が匿名なら再入を判定できず、期限付き待機は期限で終わる。作成が panic した場合は、作成中マーカーを保持済みの失敗へ置き換えて待機者を起床する（#151・#152）。[actor_system_extensions.rs](../../crates/fraktor-actor-kernel/src/kernel/actor/actor_system/actor_system_extensions.rs)
- 失敗した ID で Pekko の `hasExtension` を呼ぶとキャッシュ済み例外が出る。Rust では `false` が返り、`extension` から同じ内容の `ExtensionError` を取得する。未登録 ID の `extension` について、原典の API コメントは `IllegalStateException` と記す。実装は `IllegalArgumentException` を投げる。今回のモデルは実装の「未登録」を結果として扱い、Rust の再生は `ExtensionNotRegistered` を照合する。[ActorSystem.scala:729–741](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala#L729-L741)・[1208–1222](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala#L1208-L1222)・[1254–1259](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala#L1254-L1259)・[actor_system_extensions.rs](../../crates/fraktor-actor-kernel/src/kernel/actor/actor_system/actor_system_extensions.rs)
- Pekko は名前の解決に失敗した `pekko.extensions` の項目を飛ばすが、解決済み ID の生成例外は呼び出し元へ返す。Rust の起動列は型付き ID を直接受け取る。失敗した ID の後に置いたファクトリは呼ばれず、Rust では起動エラーの返却時点で破棄も進む。明示的な `terminate` 呼び出しだけを消しても `ActorSystem::drop` が終了を進めるため、終了の負の対照では両方を迂回して終了結果が残らないことを観測する。[ActorSystem.scala:1268–1290](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala#L1268-L1290)・[extension_startup.rs:29–52](../../crates/fraktor-actor-kernel/src/kernel/actor/extension/extension_startup.rs#L29-L52)・[actor_system_value.rs:940–955](../../crates/fraktor-actor-kernel/src/kernel/actor/actor_system/actor_system_value.rs#L940-L955)
