<!-- entry-source-sha256: a90ac4a788117470ee432a8163c75c4055e21d842920e4e6d3d56b9b6e610335 -->

# LumiBot AI Trading

[English](README.md) · [中文](README.zh-CN.md) · [Español](README.es.md) · [Français](README.fr.md) · [Deutsch](README.de.md) · [日本語](README.ja.md) · [한국어](README.ko.md) · [Português](README.pt.md) · **Русский**

**Создавайте торговых ИИ-агентов, проверяйте их на истории и торгуйте той же стратегией.**

LumiBot: бесплатный Python-фреймворк с открытым исходным кодом для торговых ботов. Пишите правила на Python, поручайте решения ИИ-агентам или сочетайте оба подхода. Проверяйте стратегию на исторических данных, изучайте решения и сделки, затем подключайте брокера для симуляции или реальной торговли.

**Бесплатный еженедельный конкурс (Выиграйте $50):** [Участвовать бесплатно](https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=weekly_competition&utm_content=readme_top_competition) · **Полная документация:** [lumibot.lumiwealth.com](https://lumibot.lumiwealth.com/?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_docs_link) · **Облачная платформа:** [BotSpot.trade](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_text_link) · **MCP:** [BotSpot для ИИ-ассистентов](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_link)

> **Настоятельно рекомендуется: подключите бесплатный [BotSpot MCP](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_free).** Дайте Claude, Codex, Antigravity, Cursor, VS Code или ChatGPT навыки создания стратегий LumiBot, бесплатные новости, макроданные и отчёты SEC, облачные бэктесты с графиками, круглосуточные запуски по расписанию, сообщество и маркетплейс, а также подключение брокера в 1 клик. Он также добавляет инструменты анализа в реальном времени для собственных ИИ-агентов LumiBot (`lumibot connect botspot`). [Зачем подключать](https://lumibot.lumiwealth.com/botspot_mcp.html?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_why#why-botspot-mcp)

Это краткое изложение английского README и главной страницы документации. Полный код находится в [английском README](README.md) и [документации](https://lumibot.lumiwealth.com/).

## Почему LumiBot

- **Встроенные торговые ИИ-агенты:** исследуют данные, рассуждают и выставляют заявки по вашим инструкциям.
- **Сначала бэктест, затем торговля:** проверяйте решения ИИ и правила Python на истории с графиками, сделками и журналами.
- **Одна стратегия для бэктеста и торговли:** сохраняйте класс стратегии, меняя источник данных и конфигурацию запуска с брокером.
- **Разные классы активов:** акции, опционы, фьючерсы, валюты, криптовалюты и рынки прогнозов в зависимости от [поддерживаемого брокера](https://lumibot.lumiwealth.com/brokers.all.html).
- **Бесплатные фундаментальные данные:** отчёты о прибылях и убытках, балансы и денежные потоки из отчётов SEC и готовые показатели (P/E, маржа, рост) в том виде, в каком они были известны на каждую дату. Бэктесты не видят будущего. [Фундаментальные данные](https://lumibot.lumiwealth.com/fundamentals.html).
- **Решение доходит до брокера.** Просматривайте заявки, исполнения и записи решений. [Как устроено исполнение](https://lumibot.lumiwealth.com/execution_gap.html).

## Три способа создать стратегию

1. **[ИИ-стратегии](README.md#run-your-first-ai-backtest):** пишите промпты для торговых агентов, которые исследуют рынки и выставляют заявки.
2. **[Стратегии на Python](README.md#backtest-a-strategy):** пишите детерминированные правила, индикаторы и отбор по отчётам SEC на Python.
3. **[Гибридные стратегии](README.md#build-a-hybrid-strategy):** сочетайте сигналы и управление риском на Python с ИИ-проверкой.

## Начало работы

Нужен Python 3.10 или новее. Запустите пример бэктеста на бесплатных дневных данных:

```bash
pip install lumibot
lumibot demo
```

Для ИИ-примеров нужны учётные данные модели; вызовы могут быть платными. Для симуляции или реальной торговли нужны счёт и учётные данные брокера. См. [ИИ-пример](README.md#run-your-first-ai-backtest), [настройку CLI](https://lumibot.lumiwealth.com/cli.html) и [режимы запуска](https://lumibot.lumiwealth.com/strategy_run_modes.html). Бэктест не гарантирует будущие результаты.

## Бесплатный еженедельный конкурс ИИ-трейдинга (Выиграйте $50)

> **ВЫИГРЫВАЙТЕ $50 КАЖДУЮ НЕДЕЛЮ · Сможете обогнать меня в ИИ-трейдинге на этой неделе?**
>
> Торгуйте в прямом эфире против Rob Grzesik (создателя LumiBot) со своим брокером или бесплатным учебным счётом. Превзойдите мой недельный результат и выиграйте $50 наличными (приз растёт на $50, если никто не обогнал Rob).
>
> | Формат | Подходящие счета | Приз | Участие |
> | :--- | :--- | :--- | :--- |
> | Еженедельный рейтинг против Rob Grzesik | Свой брокер или бесплатный учебный счёт | **$50** за 1-е место выше Rob (+$50, если никто не победил) | **$0** (Бесплатно, без карты) |
>
> **[Участвовать в конкурсе бесплатно →](https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=weekly_competition&utm_content=readme_competition_card_cta)**
>
> *Покупка не требуется. Для правомочных участников 18+. Недействительно там, где запрещено законом. Организатор: Lumiwealth, Inc. Официальные правила, Условия использования и раскрытие рисков: [https://botspot.trade/terms](https://botspot.trade/terms?utm_source=github&utm_medium=readme&utm_campaign=weekly_competition&utm_content=readme_competition_terms).*

## Подключите ИИ-ассистента и дайте агентам суперсилы

**Дайте вашим агентам LumiBot суперсилы с BotSpot MCP.** Подключите бесплатный BotSpot MCP один раз в Claude, Codex и Antigravity (а также в Cursor, VS Code или веб- и мобильной версии ChatGPT без локальной настройки) и получите бесплатные рыночные данные и отчёты SEC, облачные бэктесты на Spot Charts, отслеживание ордеров и подключение брокера в 1 клик.

![BotSpot MCP для Claude, Codex, Antigravity и агентов LumiBot](https://raw.githubusercontent.com/Lumiwealth/lumibot/dev/docs/assets/docs-cards/banner-botspot-mcp.png)

**[Подключить бесплатный MCP →](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=readme_mcp_card_cta)** · Подключение бесплатно (облачные лимиты зависят от тарифа) · Локально: [бесплатные навыки LumiBot](https://github.com/Lumiwealth/lumibot-trading-skills) · Инструменты в стратегии: [руководство BotSpot MCP](https://lumibot.lumiwealth.com/botspot_mcp.html)

Чтобы добавить инструменты исследования прямо в Python-стратегию, выполните команду в папке стратегии (или скажите Claude Code, Codex, Antigravity или Cursor: «Подключи этот проект LumiBot к BotSpot MCP»):

```bash
lumibot connect botspot
```

[BotSpot MCP → LumiBot](README.md#strategy-botspot-research)

## Хостинг и запуск стратегии 24/7

**Разверните LumiBot 24/7 за секунды, дешевле выделенного VPS.** Загрузите вашу точную стратегию LumiBot и быстро переходите к торговле: встроенные рыночные данные, автоматическое обновление токенов брокера, отслеживание ордеров и уведомления в одном месте, либо разверните бота самостоятельно на Render или Replit ([руководство по размещению](https://lumibot.lumiwealth.com/deployment.html)).

**[Развернуть моего бота →](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot_cloud&utm_content=readme_hosting)** · [Полное руководство по хостингу](https://lumibot.lumiwealth.com/deployment.html)

## Изучите фреймворк

[Примеры Python](https://lumibot.lumiwealth.com/examples.html) · [ИИ-примеры](https://lumibot.lumiwealth.com/agents_examples.html) · [Strategy API](https://lumibot.lumiwealth.com/strategy_api_overview.html) · [Брокеры](https://lumibot.lumiwealth.com/brokers.all.html) · [Фундаментальные данные](https://lumibot.lumiwealth.com/fundamentals.html) · [Хостинг 24/7](https://lumibot.lumiwealth.com/deployment.html)

Программное обеспечение с открытым исходным кодом под лицензией GNU GPL v3 (предоставляется «как есть», без гарантий), исключительно для образовательных и программных целей; не является инвестиционной рекомендацией. Lumiwealth, Inc. не является зарегистрированным инвестиционным советником, брокером-дилером или советником по торговле товарами (CTA). Торговля сопряжена с существенным риском потерь; бэктесты и исторические результаты носят гипотетический характер (17 CFR 4.41) и не гарантируют будущую доходность. Условия и риски: [https://botspot.trade/terms](https://botspot.trade/terms?utm_source=github&utm_medium=readme&utm_campaign=lumibot_ai_trading&utm_content=readme_disclaimer_terms).
