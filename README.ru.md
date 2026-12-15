<!-- entry-source-sha256: ec685211444f4d813ffe1171d9d957ec0dcfaa4bf6abdef87ee163c8c83d2633 -->

# LumiBot AI Trading

[English](README.md) · [中文](README.zh-CN.md) · [Español](README.es.md) · [Français](README.fr.md) · [Deutsch](README.de.md) · [日本語](README.ja.md) · [한국어](README.ko.md) · [Português](README.pt.md) · **Русский**

**Создавайте торговых ИИ-агентов, проверяйте их на истории и торгуйте той же стратегией.**

LumiBot: бесплатный Python-фреймворк с открытым исходным кодом для торговых ботов. Пишите правила на Python, поручайте решения ИИ-агентам или сочетайте оба подхода. Проверяйте стратегию на исторических данных, изучайте решения и сделки, затем подключайте брокера для симуляции или реальной торговли.

**Бесплатный еженедельный конкурс (Выиграйте $50):** [Участвовать бесплатно](https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=weekly_competition) · **Полная документация:** [lumibot.lumiwealth.com](https://lumibot.lumiwealth.com/?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_docs_link) · **Облачная платформа:** [BotSpot.trade](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_text_link) · **MCP:** [BotSpot для ИИ-ассистентов](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_link)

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
> Торгуйте в прямом эфире против Rob Grzesik (создателя LumiBot) со своим брокером или бесплатным учебным счётом. Превзойдите мой недельный результат и выиграйте $50 наличными (невостребованный приз переносится).
>
> | Формат | Подходящие счета | Приз | Участие |
> | :--- | :--- | :--- | :--- |
> | Еженедельный рейтинг против Rob Grzesik | Свой брокер или бесплатный учебный счёт | **$50** за 1-е место выше Rob (переносимый приз) | **$0** (Бесплатно, без карты) |
>
> **[Участвовать в конкурсе бесплатно →](https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=weekly_competition)**
>
> *Покупка не требуется. Для правомочных участников 18+. Недействительно там, где запрещено законом. Организатор: Lumiwealth, Inc. Официальные правила, Условия использования и раскрытие рисков: [https://botspot.trade/terms](https://botspot.trade/terms).*

## Дайте агентам суперсилы, бесплатно

Подключите BotSpot MCP к стратегии LumiBot: экономические данные, новости, документы SEC, стратегии Marketplace и знания сообщества.

![Дайте агентам суперсилы, бесплатно](https://raw.githubusercontent.com/Lumiwealth/lumibot/dev/docs/assets/readme/botspot_mcp_superpowers.png)

Ваш помощник уже подключён к BotSpot? Скажите: «Подключи этот проект LumiBot к BotSpot MCP». Он может создать API-ключ и сохранить настройки за вас.

**[Подключить агентов](https://lumibot.lumiwealth.com/botspot_mcp.html)**

Выполните эту команду в папке стратегии, войдите в аккаунт и подтвердите подключение, затем снова запустите стратегию. Настройки сохраняются в файле `.env` проекта, а LumiBot автоматически добавляет исследовательские инструменты при создании агента. Укажите в `system_prompt`, что исследовать, и попросите приводить источники, даты и ограничения исторических данных.

```bash
lumibot connect botspot
```

[BotSpot MCP → LumiBot](README.md#strategy-botspot-research)

## Подключите ИИ-ассистента

**Превратите Claude, ChatGPT или Codex в конструктор торговых ботов.** Подключите бесплатный BotSpot MCP за 60 секунд в Claude, ChatGPT, Codex, Cursor или VS Code. Ассистент пишет код LumiBot, запускает облачные бэктесты, загружает отчёты SEC и подключает брокера.

**[Подключить бесплатный MCP →](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_free)** · Подключение бесплатно (облачные лимиты зависят от тарифа) · Локально: [бесплатные навыки LumiBot](https://github.com/Lumiwealth/lumibot-trading-skills) · Инструменты в стратегии: [руководство BotSpot MCP](https://lumibot.lumiwealth.com/botspot_mcp.html).

## Хостинг и запуск стратегии 24/7

**Закройте ноутбук. Ваш LumiBot продолжит торговать 24/7.** Загрузите тот же код LumiBot, который написали локально: мы берём на себя серверы, расписание, авторизацию брокера, уведомления и мгновенную остановку, либо разверните бота самостоятельно на Render или Replit ([руководство по размещению](https://lumibot.lumiwealth.com/deployment.html)).

**[Развернуть моего бота →](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot_cloud&utm_content=readme_hosting)** · [Полное руководство по хостингу](https://lumibot.lumiwealth.com/deployment.html)

## Изучите фреймворк

[Примеры Python](https://lumibot.lumiwealth.com/examples.html) · [ИИ-примеры](https://lumibot.lumiwealth.com/agents_examples.html) · [Strategy API](https://lumibot.lumiwealth.com/strategy_api_overview.html) · [Брокеры](https://lumibot.lumiwealth.com/brokers.all.html) · [Фундаментальные данные](https://lumibot.lumiwealth.com/fundamentals.html) · [Хостинг 24/7](https://lumibot.lumiwealth.com/deployment.html)

Программное обеспечение с открытым исходным кодом под лицензией GNU GPL v3 (предоставляется «как есть», без гарантий), исключительно для образовательных и программных целей; не является инвестиционной рекомендацией. Lumiwealth, Inc. не является зарегистрированным инвестиционным советником, брокером-дилером или советником по торговле товарами (CTA). Торговля сопряжена с существенным риском потерь; бэктесты и исторические результаты носят гипотетический характер (17 CFR 4.41) и не гарантируют будущую доходность. Условия и риски: [https://botspot.trade/terms](https://botspot.trade/terms).
