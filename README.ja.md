<!-- entry-source-sha256: ec685211444f4d813ffe1171d9d957ec0dcfaa4bf6abdef87ee163c8c83d2633 -->

# LumiBot AI Trading

[English](README.md) · [中文](README.zh-CN.md) · [Español](README.es.md) · [Français](README.fr.md) · [Deutsch](README.de.md) · **日本語** · [한국어](README.ko.md) · [Português](README.pt.md) · [Русский](README.ru.md)

**AI トレーディングエージェントを作り、バックテストし、同じ戦略で取引する。**

LumiBot は無料のオープンソース Python フレームワークです。Python のルール、AI エージェントの判断、または両方を組み合わせて取引ボットを作れます。過去データで検証し、判断と取引を確認して、模擬取引や実取引のブローカーに接続できます。

**毎週無料の競技会（$50 を獲得）：** [無料で参加](https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=weekly_competition) · **完全ドキュメント：** [lumibot.lumiwealth.com](https://lumibot.lumiwealth.com/?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_docs_link) · **マネージドクラウド：** [BotSpot.trade](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_text_link) · **MCP：** [AI コーディングエージェント向け BotSpot](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_link)

このページは英語 README とドキュメントのホームページの要約です。完全なコードは [英語 README](README.md) と [ドキュメント](https://lumibot.lumiwealth.com/) にあります。

## LumiBot を選ぶ理由

- **ネイティブな AI 取引：** プロンプトに基づき、エージェントが調査、推論、発注を行います。
- **取引前にバックテスト：** AI の判断と Python ルールを過去データで評価し、チャート、取引、ログを確認できます。
- **検証と取引で同じ戦略を使用：** 戦略クラスを維持し、データソースとブローカーの実行設定を変更します。
- **複数の資産クラス：** [対応ブローカー](https://lumibot.lumiwealth.com/brokers.all.html) に応じて、株式、オプション、先物、外国為替、暗号資産、予測市場に対応します。
- **無料のファンダメンタルデータ：** SEC 報告書の損益計算書、貸借対照表、キャッシュフローと、すぐ使える指標（PER、利益率、成長率）を、各日付で公開されていた値のまま使えます。バックテストに未来の情報は混ざりません。[ファンダメンタルデータ](https://lumibot.lumiwealth.com/fundamentals.html)。
- **判断をブローカーに届けます。** 注文、約定、判断の記録を確認できます。[実行の仕組み](https://lumibot.lumiwealth.com/execution_gap.html).

## 戦略を作る 3 つの方法

1. **[AI ネイティブ戦略](README.md#run-your-first-ai-backtest)：** 市場調査と発注を行う取引エージェントのプロンプトを記述します。
2. **[Python 戦略](README.md#backtest-a-strategy)：** 決定的なルール、テクニカル指標、SEC ファンダメンタル抽出を Python で実装します。
3. **[ハイブリッド戦略](README.md#build-a-hybrid-strategy)：** Python のシグナルやリスク管理に AI の調査・承認を組み合わせます。

## はじめに

Python 3.10 以降が必要です。無料の日足データを使うサンプルのバックテストを実行できます。

```bash
pip install lumibot
lumibot demo
```

AI の例にはモデルの認証情報が必要で、呼び出しには料金がかかる場合があります。模擬取引や実取引にはブローカー口座と認証情報が必要です。[AI の例](README.md#run-your-first-ai-backtest)、[CLI 設定](https://lumibot.lumiwealth.com/cli.html)、[実行モード](https://lumibot.lumiwealth.com/strategy_run_modes.html) を参照してください。バックテストは将来の成績を保証しません。

## 毎週無料の AI トレーディング競技会（$50 を獲得）

> **毎週 $50 を獲得 · 今週の AI 取引で私に勝てますか？**
>
> 自分のブローカー口座または無料の模擬口座で、LumiBot 開発者 Rob Grzesik とリアルタイム対決できます。週間リターンを上回って $50 を獲得しましょう（未獲得の賞金は翌週へ繰り越されます）。
>
> | 形式 | 参加可能な口座 | 賞金 | 参加費 |
> | :--- | :--- | :--- | :--- |
> | Rob Grzesik との週間リターン対決 | 自分のブローカー口座または無料模擬口座 | Rob を上回る 1 位に **$50**（繰越賞金あり） | **$0**（無料、クレジットカード不要） |
>
> **[無料競技会に参加する →](https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=weekly_competition)**
>
> *購入不要。18+ 歳の適格な参加者が対象、禁止地域では無効です。主催：Lumiwealth, Inc. 公式ルール・利用規約・リスク開示：[https://botspot.trade/terms](https://botspot.trade/terms)。*

## エージェントにスーパーパワーを。接続は無料

LumiBot戦略にBotSpot MCPを接続すると、経済データ、ニュース、SEC文書、Marketplaceの戦略、Communityの知識を利用できます。

![エージェントにスーパーパワーを。接続は無料](https://raw.githubusercontent.com/Lumiwealth/lumibot/dev/docs/assets/readme/botspot_mcp_superpowers.png)

すでにアシスタントをBotSpotに接続していますか？「このLumiBotプロジェクトをBotSpot MCPに接続して」と伝えてください。アシスタントがAPIキーを作成し、設定を保存できます。

**[エージェントを接続する](https://lumibot.lumiwealth.com/botspot_mcp.html)**

戦略のフォルダーで次のコマンドを実行し、サインインして接続を承認した後、戦略を再実行します。設定はプロジェクトの `.env` に保存され、エージェントを作成すると LumiBot が調査ツールを自動的に追加します。`system_prompt` に調査内容を記載し、出典、日付、過去データの制約を示すよう指示してください。

```bash
lumibot connect botspot
```

[BotSpot MCP → LumiBot](README.md#strategy-botspot-research)

## AI アシスタントを接続

**Claude、ChatGPT、Codex をトレーディングボット作成ツールに。** 無料の BotSpot MCP を 60 秒で接続（Claude、ChatGPT、Codex、Cursor、VS Code 対応）。AI アシスタントが LumiBot コード作成、クラウドバックテスト、SEC 報告書取得、ブローカー接続を実行します。

**[無料 MCP を接続 →](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_free)** · 接続は無料（ホスト機能はプランに依存） · ローカル支援：[無料 LumiBot トレーディングスキル](https://github.com/Lumiwealth/lumibot-trading-skills) · 戦略内データ：[BotSpot MCP ガイド](https://lumibot.lumiwealth.com/botspot_mcp.html)。

## 戦略を 24 時間 365 日ホストして稼働

**ノート PC を閉じても、LumiBot は 24 時間取引を続けます。** ローカルで書いた同じ LumiBot コードをアップロードするだけで、サーバー・スケジュール・ブローカー認証・通知・ワンクリック停止に対応。Render や Replit でのセルフホストも可能です（[ホスティングガイド](https://lumibot.lumiwealth.com/deployment.html)）。

**[ボットをデプロイ →](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot_cloud&utm_content=readme_hosting)** · [ホスティングとデプロイのガイド](https://lumibot.lumiwealth.com/deployment.html)

## フレームワークを調べる

[Python の例](https://lumibot.lumiwealth.com/examples.html) · [AI の例](https://lumibot.lumiwealth.com/agents_examples.html) · [Strategy API](https://lumibot.lumiwealth.com/strategy_api_overview.html) · [ブローカー](https://lumibot.lumiwealth.com/brokers.all.html) · [ファンダメンタルデータ](https://lumibot.lumiwealth.com/fundamentals.html) · [24/7 ホスティング](https://lumibot.lumiwealth.com/deployment.html)

本オープンソースソフトウェアは GNU GPL v3 のもと現状有姿（AS IS、無保証）で提供され、教育およびソフトウェアツール用途のみを目的とし、投資助言ではありません。Lumiwealth, Inc. は登録投資助言業者、ブローカー・ディーラー、商品取引顧問ではありません。取引には重大な損失リスクがあり、バックテストおよび過去の結果は仮想的（17 CFR 4.41）であり将来の成績を保証しません。利用規約とリスク開示：[https://botspot.trade/terms](https://botspot.trade/terms)。
