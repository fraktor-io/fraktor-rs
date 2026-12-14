# アーキテクチャ

[English](architecture.md) | 日本語

`fraktor-rs` は各サブシステムを `*-port`、`*-domain`、`*-kernel`、`*-adaptor-*`、公開ファサードの 5 つの役割に分けています。この分割によって `no_std` 互換性を保ち、ホスト I/O を分離し、純粋な判定ロジックを形式検証へ接続できます。

## 層の構成

| 層 | 代表クレート | 依存先 | 実行環境 |
|:---|:---|:---|:---|
| **ポート（`*-port`）** | `fraktor-actor-port`, `fraktor-stream-port`, `fraktor-remote-port` | ワークスペース内・外部ともに依存なし | `no_std` |
| **ドメイン（`*-domain`）** | `fraktor-actor-kernel-domain`, `fraktor-actor-typed-domain`, `fraktor-stream-kernel-domain`, `fraktor-remote-kernel-domain` | ワークスペース内・外部ともに依存なし | `no_std` |
| **カーネル（`*-kernel`, `*-typed`）** | `fraktor-actor-kernel`, `fraktor-actor-typed`, `fraktor-stream-kernel`, `fraktor-remote-kernel` | 対応する `*-port`・`*-domain`（必要に応じて最小限の `no_std` 同期クレート） | `no_std` + `alloc` |
| **アダプター（`*-adaptor-*`）** | `fraktor-actor-adaptor-std`, `fraktor-actor-adaptor-tokio`, `fraktor-stream-adaptor-std`, `fraktor-stream-adaptor-deflate`, `fraktor-stream-adaptor-zstd` | 対応する `*-port` と対象ランタイムまたはコーデッククレート | `std`（`deflate` のみ `no_std` + `alloc`） |
| **公開ファサード / バンドル** | `fraktor-actor`, `fraktor-stream` | カーネル・ポート・feature で選ぶアダプター | `std` 任意（`fraktor-actor`）/ `std`（`fraktor-stream`） |

## 各層を分ける理由

### ポート（`*-port`）

ポートクレートは、カーネルが外部とやり取りするためのトレイト境界を定義します。実行ホスト、時計、スポーナー、ログ出力先、圧縮コーデック、トランスポート境界がここに当たります。依存を持たないことで、カーネルとアダプターが狭いトレイト境界だけで結び付き、プラットフォーム固有の型がコアロジックへ漏れ出さなくなります。

### ドメイン（`*-domain`）

ドメインクレートは、外部依存を持たない純粋な値オブジェクト、状態遷移、判定関数をまとめます。I/O やロックや外部クレートを含まないため、Charon と Aeneas でクレート全体をそのまま Lean 4 へ変換し、機械検証された証明を付けられます。

### カーネル（`*-kernel` と `fraktor-actor-typed`）

カーネルクレートは、アクターのスケジューリング、スーパービジョン、型付きビヘイビア、リアクティブストリームグラフ、リモートプロトコルのフレーミングといった状態機械を、`*-port` と `*-domain` だけに対して実装します。`std` と非同期ランタイムから切り離されているため、サーバー環境、決定的なテスト、ベアメタルの `thumbv7em-none-eabihf` で同じコードが動きます。

### アダプター（`*-adaptor-*`）

アダプタークレートは、Rust 標準ライブラリ、Tokio、`miniz_oxide`、`zstd` など具体的な実行環境やコーデック向けに `*-port` トレイトを実装します。アダプターを独立させることで、利用側のバイナリは実際にリンクするランタイムや圧縮コーデックの依存だけを持ち込めます。

### 公開ファサードバンドル

公開ファサード（`fraktor-actor`、`fraktor-stream`）は、カーネルと feature で切り替えるアダプターを束ね、通常の `std` や Tokio ビルドで使いやすい入口を提供します。`fraktor-actor` は `links = "fraktor_actor_execution_host"` を宣言しており、1 つのバイナリに複数の実行ホスト実装が重複してリンクされるのを Cargo の段階で防ぎます。

## 依存の向き

依存は常に内側の `*-port` と `*-domain` へ向かい、カーネルからアダプターやテストキットへ逆流しません。

```text
                 +---------------------+
                 |  公開ファサード      |  (fraktor-actor, fraktor-stream)
                 +----------+----------+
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

- `fraktor-actor-typed` は Pekko の typed 層が classic 層の上に載るのと同様に、`fraktor-actor-kernel`、`fraktor-actor-port`、`fraktor-actor-typed-domain`、および公開値オブジェクト用の `fraktor-actor-kernel-domain` に依存します。
- `fraktor-stream-kernel` は `fraktor-actor-kernel`、`fraktor-actor-port`、`fraktor-stream-port`、`fraktor-stream-kernel-domain` に依存します。
- `fraktor-remote-kernel` は `fraktor-remote-port`、`fraktor-remote-kernel-domain`、`fraktor-actor-kernel-domain` に依存し、リモートプロトコルを sans-IO に保ちます。
- テストキット（`fraktor-testkit`、`fraktor-testkit-typed`、`fraktor-stream-testkit`）は本番クレートの外に置き、テスト専用コードが本番ビルドに混ざらないようにしています。

## `no_std` と `std` の境界

1. **本番カーネルでの `std` 禁止:** `fraktor-actor-kernel`、`fraktor-actor-typed`、`fraktor-stream-kernel`、既定 feature の `fraktor-remote-kernel` は、テスト以外のコードで `std` や `#[cfg(feature = "std")]` を使いません。
2. **同期プリミティブ:** アクターカーネルは portable atomics を使った `no_std` 対応の `Arc` と `Weak` ラッパーを用い、`std::sync` への直接依存を避けています。64 ビットアトミック命令を持たない 32 ビット組み込みターゲットでは `critical-section` 経由で動作します。
3. **ブロッキング API の feature 分離:** 呼び出しスレッドを待機させる操作（`ActorSystem::close` やブロッキング待機ドライバーなど）は `fraktor-actor-kernel` の `blocking-api` feature に分離し、`fraktor-actor` の `std` feature が有効なときだけ公開します。
4. **実行ホストからの乱数供給:** アクターシステムの UID は、リンクされたアダプターが実装する `ExecutionHost::random_u64` から取得します。標準ライブラリ環境では `fraktor-actor-adaptor-std` が供給し、`no_std` バイナリでは対象プラットフォーム向けのアダプターが乱数とスケジューリングを供給します。

## 関連ページ

- [概要](overview.ja.md) — プロジェクトの目標と全ワークスペースクレート一覧。
- [Pekko との違い](pekko-differences.ja.md) — `no_std` や Rust の所有権が Pekko v2.0.0 との違いにどう表れるか。
- [用語集](glossary.ja.md) — アーキテクチャとランタイムの基本用語。
