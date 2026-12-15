<!-- entry-source-sha256: ec685211444f4d813ffe1171d9d957ec0dcfaa4bf6abdef87ee163c8c83d2633 -->

# LumiBot AI 交易框架

[English](README.md) · **中文** · [Español](README.es.md) · [Français](README.fr.md) · [Deutsch](README.de.md) · [日本語](README.ja.md) · [한국어](README.ko.md) · [Português](README.pt.md) · [Русский](README.ru.md)

**构建 AI 交易智能体，先回测，再用同一套策略连接券商。**

LumiBot 是一个免费、开源的 Python 交易机器人框架。你可以编写 Python 交易规则，让 AI 智能体做决策，或结合两者。框架支持历史回测、决策与交易记录，以及模拟盘或实盘券商连接。

**免费每周竞赛（赢取 $50）：** [免费参加](https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=weekly_competition) · **完整文档：** [lumibot.lumiwealth.com](https://lumibot.lumiwealth.com/?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_docs_link) · **托管云平台：** [BotSpot.trade](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_text_link) · **MCP：** [面向 AI 编程助手的 BotSpot](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_link)

这是英文 README 和文档首页的本地化摘要。完整代码与详细说明请参阅 [English README](README.md) 和[文档](https://lumibot.lumiwealth.com/)。

## 为什么选择 LumiBot

- **原生 AI 交易：** 通过提示词让智能体研究、推理和下单。
- **先回测，再交易：** 用历史数据评估 AI 决策与 Python 规则，查看图表、交易和日志。
- **回测和交易使用同一套策略：** 保留策略类，切换数据源和券商运行配置。
- **多资产类别：** 支持股票、期权、期货、外汇、加密货币和预测市场，具体取决于[券商支持范围](https://lumibot.lumiwealth.com/brokers.all.html)。
- **免费基本面数据：** 来自 SEC 报告的利润表、资产负债表、现金流量表，以及现成指标（市盈率、利润率、增长率），按每个日期当时已公开的数据提供。回测不会看到未来。[基本面数据](https://lumibot.lumiwealth.com/fundamentals.html)。
- **决策会传达到券商。** 查看订单、成交和决策记录。[执行机制说明](https://lumibot.lumiwealth.com/execution_gap.html).

## 三种策略构建方式

1. **[AI 原生策略](README.md#run-your-first-ai-backtest)：** 编写提示词让交易智能体研究市场并执行订单。
2. **[Python 策略](README.md#backtest-a-strategy)：** 直接用 Python 编写确定性规则、技术指标和 SEC 基本面筛选。
3. **[混合策略](README.md#build-a-hybrid-strategy)：** 将 Python 交易信号与仓位控制和只读 AI 审校结合起来。

## 开始使用

需要 Python 3.10 或更高版本。运行使用免费日线数据的示例回测：

```bash
pip install lumibot
lumibot demo
```

AI 示例需要模型凭据；模型调用可能收费。模拟盘或实盘交易需要相应券商的账户和凭据。查看 [AI 示例](README.md#run-your-first-ai-backtest)、[CLI 配置](https://lumibot.lumiwealth.com/cli.html)和[运行模式](https://lumibot.lumiwealth.com/strategy_run_modes.html)。回测结果不保证未来表现。

## 免费每周 AI 交易竞赛（赢取 $50）

> **每周赢取 $50 · 本周你能在 AI 交易中击败我吗？**
>
> 使用你的券商账户或免费模拟账户，与 LumiBot 创始人 Rob Grzesik 实时同场竞技。击败当周收益即可赢取 $50 现金奖励（无人击败时奖金滚存）。
>
> | 赛制 | 参赛账户 | 奖金 | 费用 |
> | :--- | :--- | :--- | :--- |
> | 每周收益排行榜对决 Rob Grzesik | 自有券商或免费模拟账户 | 击败 Rob 的第 1 名赢 **$50**（滚存奖金） | **$0**（免费，无需信用卡） |
>
> **[免费参加竞赛 →](https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=weekly_competition)**
>
> *无需购买。仅限年满 18+ 岁的合资格参与者，法律禁止地区无效。由 Lumiwealth, Inc. 赞助。官方规则、服务条款与风险披露：[https://botspot.trade/terms](https://botspot.trade/terms)。*

## 为你的智能体赋予超能力，免费连接

将 BotSpot MCP 接入 LumiBot 策略，即可使用经济数据、新闻、SEC 文件、Marketplace 策略和 Community 知识。

![为你的智能体赋予超能力，免费连接](https://raw.githubusercontent.com/Lumiwealth/lumibot/dev/docs/assets/readme/botspot_mcp_superpowers.png)

你的编程助手已连接 BotSpot？告诉它：“将这个 LumiBot 项目连接到 BotSpot MCP。”助手可以为你创建 API 密钥并保存配置。

**[连接你的智能体](https://lumibot.lumiwealth.com/botspot_mcp.html)**

在策略目录中运行下面的命令，按提示登录并批准连接，然后重新启动策略。连接设置保存在项目的 `.env` 中；创建智能体时，LumiBot 会自动附加研究工具。在 `system_prompt` 中说明要研究什么，并要求注明来源、日期及历史数据的局限。

```bash
lumibot connect botspot
```

[BotSpot MCP → LumiBot](README.md#strategy-botspot-research)

## 连接你的 AI 助手

**把 Claude、ChatGPT 或 Codex 变成你的交易机器人开发助手。** 60 秒免费连接 BotSpot MCP（支持 Claude、ChatGPT、Codex、Cursor 或 VS Code），让你的 AI 助手编写 LumiBot 代码、运行云端回测、获取 SEC 财报并关联券商。编程助手负责写代码，策略内的智能体负责运行时的交易决策。

**[免费连接 MCP →](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_free)** · 免费连接（托管使用额度取决于套餐） · 本地辅助：[免费 LumiBot 交易技能](https://github.com/Lumiwealth/lumibot-trading-skills) · 策略内研究工具：[BotSpot MCP 指南](https://lumibot.lumiwealth.com/botspot_mcp.html)。

## 24/7 托管并运行你的策略

**合上笔记本电脑，你的 LumiBot 依然 24/7 自动交易。** 上传你在本地写好的 LumiBot 代码，我们替你处理服务器、定时任务、券商登录、实时提醒和一键停止开关；或者按[托管指南](https://lumibot.lumiwealth.com/deployment.html)自行部署到 Render 或 Replit。

**[部署我的机器人 →](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot_cloud&utm_content=readme_hosting)** · [完整托管指南](https://lumibot.lumiwealth.com/deployment.html)

## 继续探索

[策略示例](https://lumibot.lumiwealth.com/examples.html) · [AI 示例](https://lumibot.lumiwealth.com/agents_examples.html) · [Strategy API](https://lumibot.lumiwealth.com/strategy_api_overview.html) · [券商](https://lumibot.lumiwealth.com/brokers.all.html) · [基本面数据](https://lumibot.lumiwealth.com/fundamentals.html) · [24/7 托管](https://lumibot.lumiwealth.com/deployment.html)

本开源软件依据 GNU GPL v3 协议按“现状”（AS IS）提供，无任何担保，仅供教育与软件工具使用，不构成投资建议。Lumiwealth, Inc. 并非注册投资顾问、券商交易商或商品交易顾问。交易存在重大亏损风险；回测与历史结果属假设性表现（17 CFR 4.41），不保证未来收益。完整条款与风险披露：[https://botspot.trade/terms](https://botspot.trade/terms)。
