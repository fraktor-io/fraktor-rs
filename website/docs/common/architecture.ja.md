# アーキテクチャ

[English](architecture.md) | 日本語

ワークスペースではランタイムの処理とホストの I/O を分離しています。アクター、ストリーム、リモート通信、永続化、設定、エッジのセッションは、次の役割に分かれています。各クレートは `crates/<group>/<role>` にあります。

## 層の構成

| 層 | 代表クレート | 依存先 | 実行環境 |
|:---|:---|:---|:---|
| **ポート（`*-port`）** | `fraktor-actor-port`, `fraktor-stream-port`, `fraktor-remote-port`, `fraktor-persistence-port`, `fraktor-edge-port` | ワークスペース内・外部ともに依存なし | `no_std` |
| **ドメイン（`*-domain`）** | `fraktor-actor-domain`, `fraktor-actor-typed-domain`, `fraktor-stream-domain`, `fraktor-remote-domain`, `fraktor-persistence-domain`, `fraktor-persistence-typed-domain`, `fraktor-coordination-domain`, `fraktor-cluster-domain`, `fraktor-cluster-sharding-domain`, `fraktor-distributed-data-domain`, `fraktor-edge-domain` | ワークスペース内・外部ともに依存なし | `no_std` |
| **カーネル（`*-kernel`, `*-typed`）** | `fraktor-actor-kernel`, `fraktor-actor-typed-kernel`, `fraktor-stream-kernel`, `fraktor-stream-typed-kernel`, `fraktor-remote-kernel`, `fraktor-persistence-kernel`, `fraktor-persistence-typed-kernel`, `fraktor-edge-kernel` | 対応する `*-port`・`*-domain` と下位のカーネル（`fraktor-actor-typed-kernel`、`fraktor-stream-kernel`、`fraktor-remote-kernel`、`fraktor-persistence-kernel` は `fraktor-actor-kernel` の上に、`fraktor-stream-typed-kernel` はアクターカーネル・型付き・ストリームカーネルの上に載る）、必要に応じて最小限の `no_std` 同期クレート | `no_std` + `alloc` |
| **アダプター（`*-adaptor-*`）** | `fraktor-actor-adaptor-std`, `fraktor-actor-adaptor-tokio`, `fraktor-actor-adaptor-wasm`, `fraktor-actor-adaptor-embassy`, `fraktor-stream-adaptor-std`, `fraktor-stream-adaptor-tokio`, `fraktor-stream-adaptor-deflate`, `fraktor-stream-adaptor-zstd`, `fraktor-remote-adaptor-std`, `fraktor-remote-adaptor-tokio`, `fraktor-persistence-adaptor-std`, `fraktor-persistence-adaptor-tokio`, `fraktor-edge-adaptor-tokio` | 対応する `*-port` と対象ランタイムまたはコーデッククレート。`wasm`・`embassy`・永続化のアダプターは対応するカーネルにも依存 | `std`（`deflate` と `embassy` は `no_std` + `alloc`） |
| **公開ファサード / バンドル** | `fraktor-actor`, `fraktor-actor-typed`, `fraktor-stream`, `fraktor-stream-typed`, `fraktor-remote`, `fraktor-persistence`, `fraktor-persistence-typed`, `fraktor-persistence-query`, `fraktor-coordination`, `fraktor-edge` | カーネルとポートに、feature で選ぶアクター・リモート・永続化のアダプター、または全ストリームアダプターを接続。`fraktor-edge` はアダプターなしで `no_std` カーネルを組み立てる | アクター・リモート・永続化では `std` は任意、ストリームでは必須、コーディネーション・永続化クエリ・エッジは `no_std` |

## 各層を分ける理由

### ポート（`*-port`）

ポートクレートは、カーネルが外部とやり取りするためのトレイト境界を定義します。実行ホスト、時計、スポーナー、ログ出力先、圧縮コーデック、トランスポート境界がここに当たります。依存を持たないことで、カーネルとアダプターが狭いトレイト境界だけで結び付き、プラットフォーム固有の型がコアロジックへ漏れ出さなくなります。

### ドメイン（`*-domain`）

ドメインクレートは、外部依存を持たない純粋な値オブジェクト、状態遷移、判定関数をまとめます。I/O やロックや外部クレートを含まないため、Charon と Aeneas でクレート全体をそのまま Lean 4 へ変換し、機械検証された証明を付けられます。

### カーネル（`*-kernel`、`fraktor-actor-typed`）

カーネルクレートは、アクターのスケジューリング、スーパービジョン、型付きビヘイビア、リアクティブストリームグラフ、リモートプロトコルのフレーミングといった状態機械を、`*-port`、`*-domain`、下位のカーネルだけに対して実装します。`fraktor-actor-typed-kernel` と `fraktor-stream-kernel` は `fraktor-actor-kernel` の上に載り、`fraktor-stream-typed-kernel` はアクター・型付き・ストリームの各カーネルの上に載ります。`std` と非同期ランタイムから切り離されているため、サーバー環境、決定的なテスト、ベアメタルの `thumbv7em-none-eabihf` で同じコードをビルドして動かせます。ただし実行時の振る舞いはホストが供給するものに左右されます。たとえば標準ライブラリのバウンダリは `UnwindCatcher` を供給するのでアクターのパニックはスーパービジョンへ渡りますが、失敗キャッチャーを持たないバウンダリではパニックが呼び出し元まで巻き戻ります。

### アダプター（`*-adaptor-*`）

アダプタークレートは、Rust 標準ライブラリ、Tokio、`miniz_oxide`、`zstd` など具体的な実行環境やコーデック向けに `*-port` トレイトを実装します。アダプターを独立させることで、プラットフォームやコーデックのクレートをカーネルから切り離せます。カーネルとポートのクレートへ直接依存するバイナリは、選んだアダプターだけをリンクします。`fraktor-stream` ファサードは `std`・`deflate`・`zstd` のアダプターを常にリンクするため、`zstd` などのコーデックを外したいバイナリは、ファサードではなく `fraktor-stream-kernel` と必要なアダプターに依存します。

### 公開ファサードバンドル

公開ファサード（`fraktor-actor`、`fraktor-stream`、`fraktor-remote`、`fraktor-persistence`）は、カーネルとアダプターを束ね、通常の `std` や Tokio ビルドで使いやすい入口を提供します。`fraktor-edge` はエッジのカーネルを組み立て、ポートの実装はアプリケーションが渡します。`fraktor-actor` はアクターアダプターを feature（`std`、`tokio`、`wasm`、`embassy`）で選びます。`fraktor-stream` は 3 つのストリームアダプターを無条件にリンクします。`fraktor-actor` は `define_execution_host!` でバイナリの実行ホストを定義し、`links = "fraktor_actor_execution_host"` を宣言しています。Cargo が `links` の値を比べるのは同じ値を宣言したパッケージどうしだけなので、この宣言が防ぐのは `fraktor-actor` のビルドが 2 つリンクされることです。宣言を持たないクレートが 2 つ目のホストを定義することは防げません。ホストの定義が 2 つあると、バイナリは重複シンボルでリンクに失敗するか、どちらか一方だけをリンクします。

`fraktor-remote` と `fraktor-persistence` は、既定で標準ライブラリのアダプターを有効にします。どちらのクレートでも `tokio` は `std` も有効にします。`fraktor-remote` では、`tokio` で `StdRemoteBundle` に加えて `TokioRemoteBundle` も使えます。`fraktor-persistence` のバンドルは `PersistenceBundle` 一つで、`tokio` を有効にすると Tokio 用のプラグイン設定を作る関数が加わります。両 feature を無効にすると、どちらのクレートもバンドルを公開しません。

`fraktor-persistence-typed` は `fraktor-persistence` の上に載り、`std`、`config`、`tokio` の各 feature をそのまま渡します。`PersistenceTypedBundle` はジャーナルとスナップショットストアを 1 つずつ持ち、両方を `PersistenceSetup` に登録し、`EventSourcedBehavior` がその 2 つを使うように設定します。この型は `std` なしでも使え、`std` が必要なのはファイル用のコンストラクターだけです。

## 依存の向き

依存は常に内側の `*-port` と `*-domain` へ向かい、カーネルからアダプターやテストキットへ逆流しません。

```text
                 +---------------------+
                 |  公開ファサード      |  (fraktor-actor, fraktor-stream, fraktor-remote,
                 +----------+----------+   fraktor-persistence, fraktor-edge)
                     /             \
                    v               v
         +-----------------+   +-------------------+
         |  アダプター      |   |  カーネル / 型付き |
         |  (*-adaptor-*)  |   |  (*-kernel,       |
         +--------+--------+   |   *-typed)        |
                  |            +----+---------+----+
                  |                 |         |
                  v                 v         v
             +---------+       +---------+  +-----------+
             |  ポート  |<------|  ポート  |  |  ドメイン  |
             | (*-port)|       | (*-port)|  | (*-domain)|
             +---------+       +---------+  +-----------+
```

サブシステム間の依存も同じ規則に従います。

- `fraktor-actor-typed-kernel` は Pekko の typed 層が classic 層の上に載るのと同様に、`fraktor-actor-kernel`、`fraktor-actor-port`、`fraktor-actor-typed-domain`、および公開値オブジェクト用の `fraktor-actor-domain` に依存します。
- `fraktor-stream-kernel` は `fraktor-actor-kernel`、`fraktor-actor-port`、`fraktor-stream-port`、`fraktor-stream-domain` に依存します。
- `fraktor-stream-typed-kernel` は `fraktor-actor-kernel`、`fraktor-actor-typed-kernel`、`fraktor-stream-kernel` に依存し、型付きアクターとストリームのステージをつなぎます。
- `fraktor-remote-kernel` は `fraktor-remote-port`、`fraktor-remote-domain`、`fraktor-actor-kernel`、`fraktor-actor-domain`、`fraktor-actor-port` に依存し、リモートプロトコルを sans-IO に保ちます。
- `fraktor-persistence-kernel` は `fraktor-persistence-port`、`fraktor-persistence-domain`、`fraktor-actor-kernel`、`fraktor-actor-port` に依存します。
- `fraktor-persistence-typed-kernel` は `fraktor-persistence-kernel`、`fraktor-persistence-port`、`fraktor-persistence-domain`、`fraktor-persistence-typed-domain`、`fraktor-actor-typed-kernel`、`fraktor-actor-kernel`、`fraktor-actor-port` の上に載ります。classic 側の永続化クレートは `fraktor-persistence-typed-domain` に依存しません。
- `fraktor-persistence-typed` は `fraktor-persistence`、`fraktor-persistence-typed-kernel`、`fraktor-persistence-kernel`、`fraktor-persistence-port` に依存します。`crates/persistence` のクレートは `fraktor-persistence-typed` に依存しません。
- `fraktor-edge*` のクレートは、同じグループのクレートだけに依存します。
- `fraktor-remote-kernel` と、バンドルの `config` feature は、crates.io の `fraktor-config-kernel` で HOCON を読みます。`fraktor-config-*` のクレートは [config-rs](https://github.com/fraktor-io/config-rs) で開発しており、互いにだけ依存します。
- `fraktor-persistence-tck` は `fraktor-persistence-kernel`、`fraktor-persistence-port` とクラシックアクターのクレートに依存します。`fraktor-persistence-testkit` には依存しません。`fraktor-persistence-testkit` のほうが dev-dependency として適合テストを自身のプラグインに実行します。
- テストキット（`fraktor-testkit`、`fraktor-testkit-typed`、`fraktor-stream-testkit`、`fraktor-remote-testkit`、`fraktor-persistence-testkit`、`fraktor-persistence-tck`）は本番クレートの外に置き、テスト専用コードが本番ビルドに混ざらないようにしています。

## `no_std` と `std` の境界

1. **本番カーネルでの `std` 禁止:** `fraktor-actor-kernel`、`fraktor-actor-typed-kernel`、`fraktor-stream-kernel`、`fraktor-stream-typed-kernel`、既定 feature の `fraktor-remote-kernel`、`fraktor-persistence-kernel`、`fraktor-edge-kernel` は、テスト以外のコードで `std` や `#[cfg(feature = "std")]` を使いません。
2. **同期プリミティブ:** アクターカーネルは portable atomics を使った `no_std` 対応の `Arc` と `Weak` ラッパーを用い、`std::sync` への直接依存を避けています。64 ビットアトミック命令を持たない 32 ビット組み込みターゲットでは `critical-section` 経由で動作します。
3. **ブロッキング API の feature 分離:** 呼び出しスレッドを待機させる操作（`ActorSystem::close` やブロッキング待機ドライバーなど）は `fraktor-actor-kernel` の `blocking-api` feature に分離しています。Cargo は依存グラフ全体で feature を統合するため、ビルド内のどれか 1 つのクレートがこの feature を有効にすれば API が使えるようになります。`fraktor-actor` は `std` feature を通じて、`fraktor-stream` は `fraktor-stream-kernel` の `blocking-api` feature を通じて有効にします。後者は `fraktor-actor` が `std` なしでビルドされていても当てはまります。判断の基準は `fraktor-actor` の `std` ではなく、`fraktor-actor-kernel/blocking-api` が有効かどうかです。
4. **実行ホストからの乱数供給:** アクターシステムの UID は、リンクされた実行ホストの `ExecutionHost::random_u64` から取得します。`std` ありの `fraktor-actor` は `fraktor-actor-adaptor-std` のホストをリンクします。`std` を無効にして `wasm` か `embassy` を有効にすると、そのアダプターのホストをリンクします。`std` なしで有効にできるのは、2 つのうち一方だけです。3 つとも無効にした `fraktor-actor` も代替ホストを定義しますが、その `random_u64` はパニックします。そのためファサード経由でアクターシステムを作るとパニックし、2 つ目のホストを定義するとファサードの定義と衝突します。独自のホストが必要な `no_std` バイナリは、`fraktor-actor` ではなく `fraktor-actor-kernel` と `fraktor-actor-port` に直接依存し、乱数とスケジューリングを供給するプラットフォーム向けホストで `define_execution_host!` を 1 回だけ呼び出します。

## 関連ページ

- [概要](overview.ja.md) — プロジェクトの目標と全ワークスペースクレート一覧。
- [Pekko との違い](pekko-differences.ja.md) — `no_std` や Rust の所有権が Pekko v2.0.0 との違いにどう表れるか。
- [用語集](glossary.ja.md) — アーキテクチャとランタイムの基本用語。
