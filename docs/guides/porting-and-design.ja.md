# Pekko v2.0.0 移植・設計・型の写し方

[English](porting-and-design.md) | 日本語

`fraktor-rs` における Apache Pekko v2.0.0 からの移植原則、型の対応、モジュール設計、着手前の確認事項をまとめる。
意味論優先の基本原則と所有権モデルの要約は [porting-rules.ja.md](porting-rules.ja.md) を正本とする。

## 1. 原典の参照方法

- 原典は Apache Pekko **v2.0.0** である。ローカルの Pekko リポジトリ作業ツリーが別バージョン（例：`v1.7.1`）を指していることがあるため、必ず `git -C <pekko-repo> show v2.0.0:<path>` で v2.0.0 の内容と行番号を確認する。別バージョンの行番号を v2.0.0 として記載しない。
  - 出どころ：開発記録（2026-11-27、`v1.7.1` 作業ツリーとの取り違え防止）
- コードの読み取りと実際の実行結果が食い違うことがあるため、迷う場合は原典を実行して振る舞いを実測する。
  - 出どころ：オーナー原則・開発記録（2026-12-06）

## 2. Pekko 互換の原則と拡張（`extends Pekko`）

- 既定の振る舞いは Pekko v2.0.0 の観察できる振る舞いと同一に保つ。設計の選択肢や承認案に、既定の振る舞いを変える案を並べない（作り直し・検査の追加・試験の除外・性能最適化も同様）。
- 互換性を保ったままの拡張（新しい API・設定・利用者が選んで使う補助）や調整は選択肢に含めてよい。
- 各選択肢には Pekko 互換への影響を 1 行で記載し、根拠として原典の `file:line` または原典での実行観測を添える。拡張案には「既定の振る舞いが原典と同一であること」「拡張を使わない利用者から見て何も変わらないこと」の根拠を添える。
- Rust や `no_std` の制約により既定の互換を保てない場合は、制約と代替案を示してオーナーの判断を求める。「環境の違い」として記録できるのは、オーナーが承認した範囲に限る。差異の記録には原典の位置と承認の根拠を添える。[差異の記録方法](../pekko-differences/README.ja.md)
  - 出どころ：オーナー（2026-12-06「どんな選択肢をとってもPekko互換の目的を壊したらダメです」「fraktor-rs extends Pekkoならよいです。互換性があってさらなる拡張や調整ならよいです」）

## 3. 失敗・`null`・例外の型の写し方

### 3.1 Scala / Java の型と Rust の型の対応

- `Either[L, R]` → `Result<R, L>`（左右が入れ替わり、`Left` が `Err`）
- `Try[T]` → `Result<T, E>`
- `Future[T]` の失敗 → 完了値の `Result` の `Err`
- `Option[T]` → `Option<T>`
- `null` になり得る値 → `Option<T>`
  - 出どころ：オーナー（2026-12-06、原典の失敗の型の写し方）

### 3.2 `null` になり得る型と `null` 判定

- 原典で `null` になり得る値（引数・戻り値・フィールド）は、Rust で必ず `Option<T>` で表す。番兵値・空文字・既定値で代用しない。既存コードで代用している箇所を見つけたら、修正するか issue に切り出す。
  - 出どころ：オーナー（2026-12-06「nullになり得るデータ型は必ずOption型にせよ」）
- 原典の `null` の扱い（`null` を渡す・返す・拒否する）は JVM 固有として除外しない。`Option::None` に対応させ、`None` の場面で原典と同じ振る舞い（拒否・空扱い・既定値）を試験として移す。
  - 出どころ：オーナー（2026-12-06「null判定は、OptionのNoneに置換え可能だろが」）

### 3.3 例外は型・`Result`・`panic!` のどれかに対応させる

Rust での形は、失敗の原因と、失敗が起きる場所で決める。原典の例外クラスの名前では決めない。

| 層 | 失敗 | Rust での形 |
|---|---|---|
| 1 | コンパイラが検査できる前提条件 | 型（`NonZero*`、検証済みのドメイン値型）または `const { assert!(...) }` |
| 2 | 不正な入力、不正な実行時状態、プロトコル違反。`IllegalArgumentException`・`IllegalStateException`・`require` 失敗に当たるものを含む | 常に `Result::Err` |
| 3 | fraktor 自身の内部不変条件の破れ（fraktor のバグ） | `panic!`・`assert!`・`debug_assert!` |

**第 1 層：コンパイラが検査できる前提条件**

- まず、不正な値を型で表せないようにする。実行時に `size > 0` を検査する代わりに `NonZeroUsize` を受け取る。定数どうしの関係や型のレイアウトは `const { assert!(...) }` で検査する。

**第 2 層：契約の範囲内の失敗**

- 常に `Result::Err` を返す。呼び出し側の誤りでしか起きない失敗でも、`panic!` や `assert!` に格下げしない。
- **公開 API・設定・構築**（`BufferFactory`・`MergeHub`・`ThrottleStage`・`FlushOnShutdown` など）：型で置き換えられない検査は、すべて `Result<_, DomainError>` で返す。アクターは `receive` や `Behaviors.setup` からビルダーを呼べる。`no_std` のホストはそこで起きた panic を捕捉できないため、アクター 1 つではなくデバイス全体が止まる。
- **アクターの実行中**：型付きの失敗値を持つ `Err(ActorError)` を返す。これで Classic の `Restart` の判断、Typed の `on_failure`、`ChildFailed` に、Pekko と同じ種類の失敗が届く。
- **ストリームのステージのコールバック**：型付きのエラーで `fail_stage(StreamError)` を呼ぶ。コールバックが `Result` を返す場合は、その `StreamError` を返す。
- `Future` の失敗、`Either::Left`、外部状態に起因する同期例外もこの層に入る。たとえば、停止済みスケジューラの `scheduleOnce` が投げる `IllegalStateException` は `ScheduleError::SchedulerShutDown` に写す。

**第 3 層：契約の範囲外の欠陥**

- `panic!`・`assert!`・`debug_assert!` は、次の 3 条件をすべて満たすときだけ使う。
  1. fraktor の内部不変条件の違反であり、コードが回復できない。
  2. 正しい入力でも不正な入力でも、外部からの入力では到達しない。
  3. 状態を黙って壊さない。壊れた状態が使われる前に、検査がコードを止める。
- `debug_assert!` はリリースビルドに残らない。検査がなくてもリリースビルドがメモリ安全で動作が定まっていて、かつ同じ条件を試験・loom モデル・MBT の再生のどれかが確かめている場合に限って使う。
- `unreachable!` は使わない。ワークスペースは `clippy::unreachable = "deny"` を設定している。型を変えて分岐そのものをなくすか、破れた不変条件を名指しするメッセージを付けて `panic!` を使う。

**従う書き方と避ける書き方**

| 避ける | 従う |
|---|---|
| 公開コンストラクタでの `assert!(size > 0)` | `NonZeroUsize` の引数、またはドメインエラーの `Err` |
| `StreamError::from_message("IllegalArgumentException: ...")` | 型付きのドメインエラーを渡す `StreamError::from_error(error)` |
| `ExtensionError::new("IllegalArgumentException", ...)` | ドメインエラーの `enum` のバリアント |
| `receive` や振る舞いの中で、プロトコル違反に対して起こす `panic!` | `Err(ActorError::custom(error))`、または型付きのエラーに対する `?` |
| ステージのコールバックの中の `panic!` | `cx.fail_stage(StreamError::from_error(error))` |

**試験と typed のメッセージアダプター**

- 原典の「例外を投げることを確かめる」ケースは JVM 固有として除外しない。`Err` の値を照合する試験として移すか、型で起こり得ないこと（`Option`・符号なし整数など）の根拠を文書に残す。`IllegalArgumentException`・`IllegalStateException`・`require` のケースを `#[should_panic]` として移さない。
- `no_std` の実行ホストは typed のメッセージアダプターで起きた panic を捕捉できないため、その panic を `MessageAdaptionFailure` として通知できない。
  回復可能な変換エラーを監督に委ねるには、アダプターで失敗を表すメッセージを返し、それを受け取った振る舞いで `Err` を返す。
  - 出どころ：オーナー（2026-12-06、2026-12-07 #1646。2026-12-26 に #3040 で 3 層へ改定）

### 3.4 公開 API 境界の `Option` / `Result`

- 型の境界面（公開 API）に現れる `Option` と `Result` の形は、原典の「`null` になり得る・失敗の返し方」と一致させる。
  - 出どころ：オーナー（2026-12-06「各型の境界面に現れるデータ型でOption型が必要なものは早急に直さないとね」「Result型も同じ」）

### 3.5 その他の Scala / Java 対応の前例

- **無制限な期間（`Duration.Inf`・`MinusInf`・`Undefined`）**：汎用の無限期間代数型は作らず、文脈ごとの型（`Option<Duration>` や `AskDeadline`・`PrettyDurationInput` のような専用 enum）で表す。
- **名前渡しとリフレクション**：名前渡し引数は遅延評価の `FnOnce() -> A` クロージャに写す。`classOf[...]` やリフレクションによる生成・拡張検索は型付きクロージャ（`Props::new`）や `TypeId` キーに写し、JVM クラス名（`getClass` / `Class.toString`）は `"class "` に `core::any::type_name::<T>()` を続けて整形する。
- **番兵戻り値とオブジェクト同一性**：見つからないことを表す `-1` は `Option::None` に、`AtomicBoolean` とモニターロックは `core::sync::atomic::AtomicBool` と `spin::Mutex<()>` に、`Throwable` の同一性（`assertSame`）は `Arc<dyn Any + Send + Sync>` 上の `Arc::ptr_eq` に写す。
- Pekko の監督用の部分関数を移植するときは、どのパターンにも一致しない失敗原因に対して `Directive::Escalate` を返す。
  Rust の `Decider` はすべての `FailureCause` に対して指示を返す必要がある。

## 4. Java・Scala 固有ケースの除外基準

- Pekko どおりに写せるものは、JVM・Scala の癖であっても伺わずにそのまま写す。
  - 出どころ：オーナー（2026-11-26、オーナー承認。[移植の作法](porting-rules.ja.md#移植の作法)）
- Java・Scala 固有のケースを除外申請・記録するときは、ケースごとに次の 3 点を必ず明記する。
  1. そのケースが守る目的（利用者に約束する振る舞い）
  2. Rust でその目的をどう達成しているか（型で起こり得ない・別の試験が見ている等、根拠となるファイルと行）
  3. 穴が残る場合の代替試験（`compile_fail` 試験など）
- (3) が必要であるにもかかわらず代替案が無い場合は、除外にしない。
  - 出どころ：オーナー（2026-12-06「目的が達成できるなら、Java/Scala固有は外してもよい。達成できない穴ができるなら、代替案が必要」）
- 除外を台帳に反映する前に、ケースごとにオーナーの承認を得る。[台帳の除外規則](porting-rules.ja.md#台帳とゴール)

## 5. 状態遷移のレシーバの形

- 値オブジェクトの状態遷移は `&mut self` が目標だが、Pekko（Scala）からそのまま写した結果が `&self` で新しい値を返す不変スタイルになっていてもよい。
- 切り出しや移植の PR で形を変えるために振る舞いを変えない。Rust らしい形への最適化は着地後に別タスクで行う。
  - 出どころ：オーナー（2026-12-07「Pekkoからそのまま写すと&mut selfではなく&selfでScala的Immutableになっているかも。これは仕方ないです。着地してから、随時Rustらしく最適化すればいい」）

## 6. モジュール構造・命名・境界・構造規約

- **低結合・高凝集**。Pekko v2.0.0 のパッケージ構成を確認し、Rust のファイルを責務ごとのモジュールにまとめる。モジュール間の依存は少なくし、向きを一方向に保つ。
  - 出どころ：オーナー（2026-12-04「なんでもかんでもフラットに置くのはやめて。低結合高凝集まもって」）
- **ファイル・ディレクトリ名**：Pekko の名前を写す場合でも、Rust のモジュールファイル名・ディレクトリ名は `snake_case` の小文字にする（例：`Logging/` ではなく `logging/`）。
  - 出どころ：オーナー（2026-12-05、`kernel/actor/Logging/` に関する指摘）
- **エラー型の名前**：Rust のエラー型の名前は、必ず `Error` で終える。Scala 風の `*Exception` という名前の型を新しく定義しない。
  - Pekko の例外を移植するときは、接尾辞を置き換える（例：`DeathPactException` は `DeathPactError` にする）。
  - `*Exception` という名前の互換シムや型エイリアスは残さない（#3038）。
  - `syn-check` の `exception-type-name` が、`crates/*/src/**` にあるこの名前の定義をすべて違反にする。
  - 利用者や通信相手に見える文面と名前には、Pekko のクラス名を残す。公開する原因の名前、直列化のマニフェスト、`AskTimeoutException` を名指す文面などが当たる。
  - 出どころ：オーナー（2026-12-26、#3038）
- **1 型 1 ファイル・再エクスポート・`syn-check`**：
  - 構造規約の検査は [ルールと強制手段の対応表](../../AGENTS.ja.md#ルールと強制手段の対応表)と [syn-check の定義](../../tools/syn-check/README.md) を参照する。
  - 再エクスポートは利用者向けの公開面であり、crate 内部のコード・試験・`tools` は定義元の crate のパスから直接参照する。許可されるのは末端モジュールの直属の親による `mod x; pub use x::X;` のみ（#1045）。
  - `syn-check` に抑制コメントの仕組みは無い（#1044）。`// syn-check: allow(...)` 等の抑制コメントはルール違反となるため、構造を直して対応する。
  - モジュールを再配置する PR では、呼び出し元を新しい定義元へ移す。旧パスだけを残す `pub use` や委譲用の互換シムは置かない。
  - 出どころ：オーナー（2026-12-04・2026-12-05、#1044・#1045）
- **Port & Adaptor と crate 構成**：
  - actor 層は `fraktor-actor-port`（`no_std`）、`fraktor-actor-domain`（`no_std`、外部を含む一切の依存を持たない純粋ドメインモデル）、`fraktor-actor-kernel`（`no_std`、ワークスペース内依存は port と kernel-domain のみ）、`fraktor-actor-adaptor-std`・`fraktor-actor-adaptor-tokio`（ワークスペース内依存は port のみ）、および利用者向けバンドル `fraktor-actor` の構成を守る。adaptor は kernel を知らず駆動しない。
  - typed 層は `fraktor-actor-typed-kernel`（`no_std`、ワークスペース内依存は port・kernel・typed-domain・kernel-domain）と `fraktor-testkit-typed`（`std`）に分かれる。classic 試験基盤は `fraktor-testkit`（`std`）が担う。`fraktor-testkit-typed` は `fraktor-testkit` に依存できる。
  - typed と typed testkit は `fraktor_actor_domain::actor` の公開値オブジェクトを定義元から参照する（#2163、オーナー裁定）。kernel 内部の判定は kernel 側で使う。Cargo の依存方向に加え、`tools/actor-architecture` がソースの参照先を検査する。bundle は dev-dependency も含めて kernel-domain に直接依存しない。
  - 機械検査の `scripts/check_crate_dependencies.py` の許可リスト（`ALLOWED`）はワークスペース内部 crate（`fraktor-*` / path 依存）間の依存方向を対象とし、外部 crate は `fraktor-actor-domain` の全面禁止および `port` / `kernel` 系のロギングファサード禁止を除き対象外である。
  - crate は必ず `crates/` のちょうど 2 階層下、`crates/<group>/<role>/Cargo.toml` に置く。`crates/<group>/bundle` のパッケージ名は `fraktor-<group>`、それ以外の `crates/<group>/<role>` は `fraktor-<group>-<role>` とする。上の testkit の 2 つの名前は、`crates/actor-testkit/bundle` と `crates/actor-testkit-typed/bundle` のまま使う。`crates/stream-typed/kernel` は、#3426 で改名するまで `fraktor-stream-typed` のままとする。`crates/stream/` と `crates/stream-testkit/` の crate は `crates/stream-typed/` の crate に依存しない。role は `domain`（純粋なドメインの crate）・`kernel`・`port`・`bundle`・`adaptor-<name>` だけとする。group と `<name>` の末尾に role の名前を付けない。付けると、`crates/actor/typed-kernel` と `crates/actor-typed/kernel` のように、2 つのパスが同じパッケージ名を求めるためである。型付き API・testkit・query のモジュールは role ではなく、それぞれ独立した group（`crates/actor-typed`・`crates/stream-testkit`・`crates/persistence-query`）にする。`scripts/check_crate_packaging.py` がこれを検査する。
  - OS や実行環境に依存する機能は port のトレイトで定義し、adaptor で実装する。たとえば乱数は kernel から port 経由で取得する。実装のない環境に合わせて固定値に置き換えない。
  - 出どころ：オーナー（2026-12-04・2026-12-05、#931、`docs/design/issue-931-crate-split.md`、`docs/design/actor-typed-plan.md`）
- **ドメインオブジェクトの配置**（すべての crate group、#3844）：純粋なドメインプリミティブ、エンティティ、不変条件を持つ値オブジェクト、純粋な判定は `crates/<group>/domain` に置き、不変条件と判定を型に持たせる。対象は `actor`・`actor-typed`・`stream`・`remote`・`persistence`・`persistence-typed`・`edge`・`cluster`・`cluster-sharding`・`distributed-data`・`coordination` である。共有する可変状態、内部可変性、トレイトオブジェクト、時計・乱数・I/O の port、アクターや実行ホストのハンドルのどれかを必要とする型は kernel に残す。移設はドメインプリミティブから始める。ドメインサービスを新設する場合は、先にオーナーの承認を得る。ドメインオブジェクトの追加・移設と同じ PR に Lean 4 の証明を添える。[Lean 4 の対象範囲](lean-aeneas.ja.md#1-位置づけと対象範囲)
  1. **型は丸ごと移す**：不変条件か判定を持つ公開値オブジェクトは、丸ごと `crates/<group>/domain` へ移す。呼び出し側は、定義元の domain crate のパスから import する。kernel 側の重複した型と、2 つの型を変換するだけのメソッドは、同じ PR で削除する。別の crate からの再エクスポートも互換シムも残さない。
  2. **単純な値は判定と一緒に移す**：自分の不変条件も判定も持たない値オブジェクトは、それらを持つ関連する型と一緒のときだけ移す。移設の理由を作るために中身の無い定理を足さない。
  3. **`alloc` を使ってよい**：`remote`・`persistence`・`edge` を含むすべての `crates/*/domain` で `alloc`（`String`・`Vec`・`BTreeMap`）を使ってよい。crate は `no_std` のままにする。
  4. **純粋な判定関数**：純粋な判定関数は `crates/*/domain` に置いてよい。Lean 4 の証明は入力の全域を対象とし、定理の文は実装を言い換えたものにしない。
  5. **`Arc` は不変な構造の共有だけ**：すべての `crates/*/domain` で標準の `alloc::sync::Arc` を使ってよい。ただし、パスの親ノードのような不変な構造を共有する場合に限る。内部可変性（`Cell`・`RefCell`・`Mutex`・`RwLock`・アトミック）と `Weak` は引き続き禁止する。ワークスペースの基準は、`thumbv7em-none-eabihf` のように `target_has_atomic = "ptr"` を満たす `no_std` ターゲットとする。
  - Rust の抽出元が `crates/*/kernel` にある新しい Lean ターゲットは、`scripts/check_lean_kernel_targets.py` が拒否する。kernel に新しい型を足すときのレビューの問いは [Pekko 移植の規約](porting-rules.ja.md#kernel-に足す新しい型)にある。
  - 出どころ：#3844 に記録したオーナーの決定
- **外部クレート依存**。既存の型と標準ライブラリで要件を満たせる場合は依存を増やさない。`parking_lot` は新規依存に加えない。ロックには `fraktor-actor-port` の `LockCell` や、`std` の adaptor で使う `std::sync` を検討する。
- **試験専用の処理・迂回コードの禁止**：
  - `kernel`・`port`・`adaptor`・`testkit` を含む製品コードに、試験専用の実行処理や迂回コードを置かない。試験だけが読む公開 API、試験専用の Cargo feature、実行の途中で止めるためだけの型引数も追加しない。
  - 試験の実装は独立した試験ファイルに置く。本体ファイルの `#[cfg(test)]` は、その試験ファイルを参照するモジュール宣言に使う。差し替えや観測は試験ファイル内か、本番の port を通じて行う。[Rust 構造規約](coding-rules.ja.md)・[PR #1022](https://github.com/fraktor-io/fraktor-rs/pull/1022)
  - 並行処理の途中に試験用の停止処理を置けない場合の MBT は、[観測可能な境界での照合](testing-and-verification.ja.md#観測可能な境界で並行処理を照合する)に従う。
- **`lib` 内試験の同期プリミティブ**：
  - `fraktor-actor` 等の `lib` 内の単体試験（`*_mbt_test.rs` 等）で Mutex が必要な場合、`std::sync::Mutex` を使うと `syn-check` の `cfg-std-forbid` に抵触するため `spin::Mutex` を使う。
  - 出どころ：開発記録（2026-12-04、#718・#843）
- **組み込み（`thumbv7em`・`embassy`）の検証範囲**：
  - 組み込み実機基盤が整うまでは、Mac 上で確認できる範囲（`std` テストおよび `cargo check -p fraktor-actor --no-default-features --target thumbv7em-none-eabihf`）で検証し、実機検証をブロッカーにしない。
  - 出どころ：オーナー（2026-11-30、#263 ほか）

## 7. 着手前の事前洗い出し

修正・実装に着手する前に次の 3 点を洗い出し、PR 本文の「影響範囲」に記載する。

1. **原典 Spec の全ケース確認**：対象機能の Pekko v2.0.0 Spec のケースをすべて挙げ、移植済みか・今回移すかを決める（実装より先に原典の試験を RED で移す）。
2. **同じ根・同じ形の兄弟経路**：同じ関数の呼び元、同じロック・再入・終了経路、同じ API の兄弟を挙げ、今回の PR に含めるか着手時点で別 issue に切り出すかを決める。
3. **CI・ワークフロー・運用の影響見積り**：CI や運用スクリプトを変更する場合は、起動条件・1 時間あたりの起動回数・他 workflow・マージキュー・ボットとの絡みを見積もる。

- 出どころ：オーナー（2026-12-06「芋づる式に問題が露呈するのは事前の考慮が無かったから」）

## 8. `docs/pekko-differences/` の運用

基本規則は [docs/pekko-differences/README.ja.md](../pekko-differences/README.ja.md) 冒頭の 4 ルールを正本とする。

- 作りの違いも、次のどれかに当たれば、利用者から見えなくても記録する。
  - 複数のアクターや系全体で共有する点（ロック・列・表など）を増やす。
  - Pekko に無い作り、または Pekko では別の場所にある作りのために、動く時や順序が変わる。
  - 失敗や、閉じたメールボックスへのメッセージの行き先を変える。
  - アクターを別の仕組みに置き換える。その逆も含む。
  - 状態の持ち主を変える。
  - メッセージを直接の書き込みに置き換える。その逆も含む。

  エントリは[形式](../pekko-differences/README.ja.md#形式と運用)に従って書く。無くす予定の違いは `Temporary`・`open` とし、無くす issue を付ける。残す違いには、理由と、その理由が無くなる条件を書き、`category` にオーナーの承認と日付を書く。承認が無ければ、この節の最後の規則に従う。

  内部の作りはノードが試す機能に当たらない。その違いを観測するケースが無ければ、エントリがあってもノードは green にできる。

  新しいコードと変更するコードに適用し、既存のコードでは見つけたときに記録する。既存のコードを一斉に洗い出す必要はない。

  出どころ：Pekko の実行モデルと意味論を保つというオーナーの決定（2026-12-23）から導いた。
- `docs/pekko-differences/<issue>-<slug>.yaml` に「一時的」のエントリを追加する PR は、同じ PR 内で戻すか、すぐ後に続く issue（番号）で戻す道筋を PR 本文とファイルに明記する。戻す道筋の無い一時的なずれは追加しない。
- 一時的なずれを戻す作業は bug と同じ扱いとし、新しい移植より優先する。
- 原典どおりに直したら、同じ PR で `status: closed` を残さず該当する `docs/pekko-differences/<file>.yaml` を削除する（履歴は Git に任せる。`AGENTS.md`）。
- Rust で同じ振る舞いを作れる差を「承認待ち」「許された差」と書かず、「原典と違う。直すのは #N、原典の行はここ」と記録して原典どおりに寄せる。
  - 出どころ：オーナー（2026-11-28）、オーナー（2026-11-28・2026-12-07）
- Pekko に合わせられないものは、作る前にオーナーに聞く。次の 2 つには、もう答えがある。
  - リフレクションのような JVM だけの仕組みは、Rust 向けに置き換えてよい。
  - `no_std` が panic を捕まえられないことは、それだけでは違いを残す理由にならない。Pekko が利用者のコードの失敗を捕まえて続ける所では、そのコードが `Result` を返す（#2750）。
  - 出どころ：オーナー（2026-12-24）

## 9. GPL 系のコードと依存を入れない

- **根拠にしてよい資料**は、Apache Pekko v2.0.0（Apache-2.0、Apache-2.0 の Akka 2.6.x 由来）のソース・Spec・文書と、その公開の振る舞い、Rust の標準ライブラリと依存 crate の公開 API の文書に限る。下記の 2 つの例外（Lightbend `config` v1.4.9（#974、Apache-2.0）と Apache Pekko Management v2.0.0（#884、Apache-2.0））とあわせ、これらが唯一許可された上流の参照元である。Pekko v2.0.0 の `LICENSE` と `NOTICE` には GPL 系の第三者コードは無い（2026-12-13 に `git -C <pekko-repo> show v2.0.0:LICENSE` と `NOTICE` で GPL・Classpath の語が無いことを確かめた）。
- **config 系 crate の例外（#974）**：`fraktor-config-*` の crate に限り、Lightbend `config` v1.4.9（Apache-2.0）の `HOCON.md`・`README.md`・`config/src/test` の試験も根拠にしてよい。Pekko v2.0.0 がこの版に依存しているためである。`config/src/main` 配下は読まない。原典の試験の本体や試験ベクタは写さず、各ケースが名指す振る舞いから試験を書き起こす。この例外はオーナーが 2026-12-18 に承認した。[config の設計](../design/config-hocon-architecture.ja.md#11-方針とライセンス)
- **クラスタの運用機能の crate の例外（#884）**：`fraktor-cluster-management-*` と `fraktor-discovery-adaptor-kubernetes` の crate の設計と実装に限り、Apache Pekko Management v2.0.0（Apache-2.0、commit `6835c9e7f3ca43d4929e13ab80f098fdf8ebdb4a`）の文書・ソースコード・試験も根拠にしてよい。Pekko v2.0.0 は、クラスタの bootstrap、運用のための HTTP の窓口、Kubernetes との連携を、この別プロジェクトに任せているためである。ほかの crate の根拠にはしない。したがって `lease-kubernetes` モジュールは対象に入らない。Pekko HTTP など、このプロジェクトが依存する別プロジェクトにも広げない。Pekko のソースと同じ決まりに従い、Java や Scala のコードを逐語的に移さず、改変して取り込んだコードのライセンスヘッダを保つ。Pekko Management から改変したコードを初めて加える変更では、その `NOTICE` をこのリポジトリの `NOTICE` にも載せる（Apache-2.0 の 4(d)）。Pekko Management v2.0.0 の `LICENSE` と `NOTICE` には GPL 系の第三者コードは無い（2026-12-23 に `git -C <pekko-management-repo> show v2.0.0:LICENSE` と `NOTICE` で確かめた）。この例外はオーナーが 2026-12-23 に承認した。
- 実装する担当は JDK・GPL 系・BSL ライセンスの実装のソースを読まない。根拠は前の項の資料に限る。
- **写さない・移さないコード（GPL 系）**は、GPL・LGPL・AGPL のライセンスのコードである。OpenJDK のソース（GPLv2 に Classpath Exception を付けたもの）を含む。Classpath Exception は JDK にリンクするプログラムのための例外で、JDK のソースを写してよいという許可ではない。禁止する形は次のとおり。
  1. 文やコメントをそのまま写す。
  2. Java や Scala などのコードを、行の並び・変数名・分岐の形を保ったまま Rust に書き換える（逐語的な移植）。
  3. 実装を写した設計メモや差分を経由して取り込む。
- **写さない・移さないコード（BSL および Akka 2.6 より後の Akka）**：Business Source License（BSL 1.1 を含む BSL 単独ライセンス）のコードや成果物を読む・参照する・翻訳する（逐語・非逐語を問わない）・改変移植する・複製する・依存することを厳禁とする（ただし下記の**依存**の規則どおり、`deny.toml` で許可された SPDX ライセンスを `OR` で選べるデュアルライセンス依存を除く）。具体的には、Akka 2.6 より後の Lightbend Akka のリリースおよびアドオン（Akka 2.7+・Akka Edge・BSL ライセンスの Akka Projections リリースを含む）のソースリポジトリ・差分・逐語／非逐語の移植をすべて禁止する。ハブアンドスポーク型のエッジ構成、断続的な接続を前提としたバッファリング、クラウド・エッジ間のプロジェクション構成といった高水準のアーキテクチャ概念は、BSL ソースや Akka 2.6 より後の Akka 実装を参照せず第一原理から独立して議論・設計してよい。ただし、実装はすべて 100% クリーンルームによる独自の Apache-2.0 Rust コードとする。
- Pekko v2.0.0 が呼んでいる・名指ししている JDK の公開 API の名前（クラス名・メソッド名）は、原典の `file:line` を示せばそのまま使ってよい。
- **レビューで見る兆し**。実装・試験コード、設計成果物、出典引用（本クリーンルーム規約を説明するリポジトリの方針・ライセンス文書を除く）の中で次のどれかを見つけたら「出どころを調べる候補」として指摘する。決めつけず、書き手には Pekko v2.0.0 の `file:line`、上の例外がその crate に許す資料、公開 API の文書のどれかで出どころを示すよう求める。許容される出どころが確認でき、かつ禁止されたソース参照・引用・ヘッダ・著作権表示（下記 3〜6）がすべて取り除かれてから指摘を閉じる。
  1. Pekko v2.0.0 に無い JDK のクラス名・メソッド名・内部のフィールド名を、そのまま型名・関数名・フィールド名に使っている。
  2. Pekko に無い JDK の実装の注釈を訳したような言い回しがある（実装の内部の手順を Java の型名やフィールド名で説明しているなど）。
  3. `@author` の行、Oracle や Sun Microsystems の著作権の行、GPL や Classpath Exception の文言がある。
  4. 出典として JDK のソースのファイル（`.java` のパスや URL）を指す注釈・コミットメッセージ・PR 本文がある。
  5. `com.lightbend.akka` のパッケージ名・名前空間、ソース由来と疑われる箇所に埋め込まれた `Business Source License` や `BSL 1.1` のヘッダ・文言（方針・ライセンス文書を除く）、Akka 2.6 より後の Lightbend 著作権表示がある。
  6. 出典として Akka 2.7+・Akka Edge・BSL ライセンスの Akka Projections のソースパス・URL、または Apache Pekko v2.0.0 に無い Akka 2.7+ 固有 API を指す注釈・設計文書・コミットメッセージ・PR 本文がある。
- 写したと分かったら、その差分を取り込まずにオーナーに知らせる。書き直しは、写したコードを見ていない担当が公開の仕様と観測できる振る舞いから行う。
- **依存**。新しい外部 crate や npm パッケージに、GPL・LGPL・AGPL・BSL（`BSL-1.1` や Business Source License など）でしか使えないもの（`deny.toml` の許可 SPDX ライセンスとのデュアルライセンスでないもの）を入れない。`MIT OR Apache-2.0 OR LGPL-2.1-or-later` や、許可ライセンス側を選べる `Apache-2.0 OR BSL-1.1` のように、`OR` で許容されるライセンスを選べる式は入れてよい。依存を足す PR と、既存の依存の版を上げる PR では、`Cargo.lock` と `package-lock.json` の差分で新しく入る版（間接依存を含む）ごとに、crates.io や npm の `license` の欄を確かめて PR 本文に書く。版を上げるとライセンスが変わることがあり、許容ライセンスの直接依存が GPL 系や BSL の間接依存を連れてくることもあるからである。MPL-2.0 はファイル単位のコピーレフトで、改変しない依存として使う限り自分たちのコードに及ばないので、入れてよい。`patches/`（patch-package）や Cargo の `[patch]` で手を入れる MPL-2.0 の依存は、改変にあたるので入れる前にオーナーに諮る。Rust 依存のライセンスは `deny.toml`（`licenses.allow` で検査、GPL・LGPL・AGPL・BSL は含まない。例外は 1 件だけで、LLVM の libFuzzer を同梱し独立ワークスペース `fuzz/` にだけリンクされる `libfuzzer-sys` に `NCSA` を許可する、#983）と `cargo deny check licenses`（`scripts/check_cargo_deny_licenses.py`、`scripts/check_pr.sh` / CI `fast-gates`）で、追跡している全 `Cargo.lock` に対して機械検査する（#2675）。npm 依存とパッチの改変有無はレビューで見る。
  - 出どころ：オーナー（2026-12-13「コーディングガイドラインに GPL 禁止と書けばレビューボットも助言してくれるかも」「新天地にはGPL依存は持ち越せません」、2026-12-20 BSL / Akka 2.7+ / Akka Edge 禁止の明文化、2026-12-23 Pekko Management の例外）
