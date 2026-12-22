# 開発環境セットアップ

[English](development-setup.md) | 日本語

## サイトをローカルで確認する

Python 3.11 以上と `uv` があれば、サイトのテストとビルドを実行できます。リポジトリのルートで次のコマンドを順に実行します。最初のコマンドでも Zensical を指定し、実際にサイトを生成するテストを含めます。

```sh
uv run --with zensical==0.1.6 bash website/scripts/run_tests.sh
uv run --with zensical==0.1.6 python3 website/scripts/build_site.py --out website/.build/site
python3 website/scripts/verify_site.py website/.build/site
python3 -m http.server 8000 --bind 127.0.0.1 --directory website/.build/site
```

ブラウザで `http://127.0.0.1:8000/` と `http://127.0.0.1:8000/ja/` を開き、同じページの英語版と日本語版を行き来できることを確認します。確認後は Ctrl+C でサーバーを停止します。

## Rust の開発環境

`rustup` で入れた Rust（ツールチェーンのバージョンは `rust-toolchain.toml` で固定）、Node.js 22 以上、npm、`jq` を用意します。組み込み向けの `no_std` ターゲットと、Quint などの開発ツールをインストールします。

```sh
rustup target add thumbv7em-none-eabihf
npm ci
```

## Apache Pekko 基準ソースの準備

台帳チェックとライセンス出自検査は、`pekko/` 配下の Apache Pekko v2.0.0 基準ソースを参照します。初回に次のスクリプトで準備します。

```sh
bash tools/pekko-source/prepare_pekko_source.sh
```

`pekko/` を必要とするゲートが選択された場合は、`scripts/check_fast_gates.sh` からも自動で呼び出されます。

## Lean の検証対象を変更する場合

Charon と Aeneas による抽出には `tools/lean/scripts/build.sh` を使います。スクリプトがマシン全体でロックを取り、抽出を 1 件ずつ実行します。証明のビルドと公理の監査は CI の Lean Verify が実行します。詳しくは [Lean ガイド](https://github.com/fraktor-io/fraktor-rs/blob/main/docs/guides/lean-aeneas.ja.md)を参照してください。

## 関連ガイド

- [fraktor-rs へのコントリビューション](contributing.ja.md)
- [テストと検証](testing-and-verification.ja.md)
- [ドキュメント方針](documentation-policy.ja.md)
