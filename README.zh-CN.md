<!-- entry-source-sha256: 1e4bbb97c7517f38b5105e2b51c118a3cbdd88f6224eedf09323a6355cfa6000 -->

# LumiBot AI 交易框架

[English](README.md) · **中文** · [Español](README.es.md) · [Français](README.fr.md) · [Deutsch](README.de.md) · [日本語](README.ja.md) · [한국어](README.ko.md) · [Português](README.pt.md) · [Русский](README.ru.md)

**构建 AI 交易智能体，先回测，再用同一套策略连接券商。**

LumiBot 是一个免费、开源的 Python 交易机器人框架。你可以编写 Python 交易规则，让 AI 智能体做决策，或结合两者。框架支持历史回测、决策与交易记录，以及模拟盘或实盘券商连接。

**完整文档：** [lumibot.lumiwealth.com](https://lumibot.lumiwealth.com/?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_docs_link) · **托管云平台：** [BotSpot.trade](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_text_link) · **MCP：** [面向 AI 编程助手的 BotSpot](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_link) · **免费每周直播构建：** [AI Trading Challenge](https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_challenge_link)

这是英文 README 和文档首页的本地化摘要。完整代码与详细说明请参阅 [English README](README.md) 和[文档](https://lumibot.lumiwealth.com/)。

## 为什么选择 LumiBot

- **原生 AI 交易：** 通过提示词让智能体研究、推理和下单。
- **先回测，再交易：** 用历史数据评估 AI 决策与 Python 规则，查看图表、交易和日志。
- **回测和交易使用同一套策略：** 保留策略类，切换数据源和券商运行配置。
- **多资产类别：** 支持股票、期权、期货、外汇、加密货币和预测市场，具体取决于[券商支持范围](https://lumibot.lumiwealth.com/brokers.all.html)。
- **免费基本面数据：** 来自 SEC 报告的利润表、资产负债表、现金流量表，以及现成指标（市盈率、利润率、增长率），按每个日期当时已公开的数据提供。回测不会看到未来。[基本面数据](https://lumibot.lumiwealth.com/fundamentals.html)。
- **决策会传达到券商。** 查看订单、成交和决策记录。[执行机制说明](https://lumibot.lumiwealth.com/execution_gap.html).

## 连接你的 AI 助手

**借助 BotSpot MCP 更快构建**

支持 Claude、ChatGPT、Codex、Cursor、VS Code 或其他兼容 MCP 的助手。编程助手帮助你构建和测试代码；策略内的智能体负责运行时的交易决策。

BotSpot MCP 提供策略构建技能、免费研究数据、带图表的回测、定时云托管、社区、策略市场和券商账户连接。连接免费；托管使用额度取决于套餐。

**[连接你的 AI 助手](https://botspot.trade/agents)**

本地编程辅助也可使用免费的 [LumiBot 交易技能](https://github.com/Lumiwealth/lumibot-trading-skills)。策略内的研究工具见 [BotSpot MCP 指南](https://lumibot.lumiwealth.com/botspot_mcp.html)。

## 更快构建，或观看每周直播

| 方式 | 你将获得 | 立即开始 |
| --- | --- | --- |
| **BotSpot Cloud & MCP** | 云端回测、SEC 与市场数据、定时云端运行，以及适用于 Claude、ChatGPT、Codex 和 Cursor 的 MCP。 | [探索 BotSpot Cloud & MCP](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=split_table_mcp) |
| **免费每周直播构建（AI Trading Challenge）** | 每周在 Zoom 观看 LumiBot 创始人 Rob Grzesik 现场构建、回测并复盘 AI 交易策略。免费参加，无需信用卡。 | [免费预约席位](https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=split_table_challenge) |

### 观看上周 AI 策略直播回放

[![Watch Rob build and trade with LumiBot](https://i.ytimg.com/vi/iLnG8AQvjLM/maxresdefault.jpg)](https://www.youtube.com/watch?v=iLnG8AQvjLM)

*观看 LumiBot 创始人 Rob Grzesik 现场构建并测试 AI 交易工作流：[在 YouTube 观看 53 分钟完整回放](https://www.youtube.com/watch?v=iLnG8AQvjLM) 或 [免费预约下周直播席位](https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=video_preview)。*

## 三种策略构建方式

1. **[AI 原生策略](README.md#run-your-first-ai-backtest)：** 修改交易智能体的提示词。
2. **[Python 策略](README.md#backtest-a-strategy)：** 用 Python 编写交易规则。
3. **[混合策略](README.md#build-a-hybrid-strategy)：** 结合 Python 规则与 AI 决策。

## 开始使用

需要 Python 3.10 或更高版本。运行使用免费日线数据的示例回测：

```bash
pip install lumibot
lumibot demo
```

AI 示例需要模型凭据；模型调用可能收费。模拟盘或实盘交易需要相应券商的账户和凭据。查看 [AI 示例](README.md#run-your-first-ai-backtest)、[CLI 配置](https://lumibot.lumiwealth.com/cli.html)和[运行模式](https://lumibot.lumiwealth.com/strategy_run_modes.html)。回测结果不保证未来表现。

## 为你的智能体赋予超能力，免费连接

将 BotSpot MCP 接入 LumiBot 策略，即可使用经济数据、新闻、SEC 文件、Marketplace 策略和 Community 知识。

![为你的智能体赋予超能力，免费连接](docs/assets/readme/botspot_mcp_superpowers.png)

你的编程助手已连接 BotSpot？告诉它：“将这个 LumiBot 项目连接到 BotSpot MCP。”助手可以为你创建 API 密钥并保存配置。

**[连接你的智能体](https://lumibot.lumiwealth.com/botspot_mcp.html)**

在策略目录中运行下面的命令，按提示登录并批准连接，然后重新启动策略。连接设置保存在项目的 `.env` 中；创建智能体时，LumiBot 会自动附加研究工具。在 `system_prompt` 中说明要研究什么，并要求注明来源、日期及历史数据的局限。

```bash
lumibot connect botspot
```

[BotSpot MCP → LumiBot](README.md#strategy-botspot-research)

## 继续探索

[策略示例](https://lumibot.lumiwealth.com/examples.html) · [AI 示例](https://lumibot.lumiwealth.com/agents_examples.html) · [Strategy API](https://lumibot.lumiwealth.com/strategy_api_overview.html) · [券商](https://lumibot.lumiwealth.com/brokers.all.html) · [基本面数据](https://lumibot.lumiwealth.com/fundamentals.html)

交易有风险，可能亏损。历史模拟不是收益保证。
