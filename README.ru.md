<!-- entry-source-sha256: ffa0bda516b1ca5df928f8b7c4c50194f17f702f7d19c869800eea67fe64e25a -->

# LumiBot AI Trading

[English](README.md) · [中文](README.zh-CN.md) · [Español](README.es.md) · [Français](README.fr.md) · [Deutsch](README.de.md) · [日本語](README.ja.md) · [한국어](README.ko.md) · [Português](README.pt.md) · **Русский**

**Создавайте торговых ИИ-агентов, проверяйте их на истории и торгуйте той же стратегией.**

LumiBot: бесплатный Python-фреймворк с открытым исходным кодом для торговых ботов. Пишите правила на Python, поручайте решения ИИ-агентам или сочетайте оба подхода. Проверяйте стратегию на исторических данных, изучайте решения и сделки, затем подключайте брокера для симуляции или реальной торговли.

**Полная документация:** [lumibot.lumiwealth.com](https://lumibot.lumiwealth.com/?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_docs_link) · **Облачная платформа:** [BotSpot.trade](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_text_link) · **MCP:** [BotSpot для ИИ-ассистентов](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_link) · **Бесплатный прямой эфир:** [AI Trading Challenge](https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_challenge_link)

Это краткое изложение английского README и главной страницы документации. Полный код находится в [английском README](README.md) и [документации](https://lumibot.lumiwealth.com/).

## Смотрите запись прямого эфира прошлой недели

<p align="center">
  <a href="https://www.youtube.com/watch?v=iLnG8AQvjLM">
    <img src="https://i.ytimg.com/vi/iLnG8AQvjLM/maxresdefault.jpg" alt="Смотрите, как Rob Grzesik в прямом эфире создаёт и тестирует бота на LumiBot" width="560">
  </a>
</p>

<p align="center">
  <a href="https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=video_preview"><strong>Забронировать бесплатное место</strong></a>
  &nbsp;&middot;&nbsp;
  <a href="https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=split_table_mcp"><strong>Подключить бесплатный BotSpot MCP</strong></a>
  &nbsp;&middot;&nbsp;
  <a href="https://www.youtube.com/watch?v=iLnG8AQvjLM">Смотреть 53-минутную запись на YouTube</a>
</p>

| Вариант | Что вы получаете | С чего начать |
| --- | --- | --- |
| **Бесплатная еженедельная сборка в прямом эфире (AI Trading Challenge)** | Смотрите, как Rob Grzesik (создатель LumiBot) каждую неделю в прямом эфире в Zoom собирает, тестирует и разбирает ИИ-стратегию. Бесплатно, без банковской карты. | [Забронировать бесплатное место](https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=split_table_challenge) |
| **BotSpot Cloud & MCP** | Облачные бэктесты, данные SEC и рынка, запуск по расписанию в облаке и MCP для Claude, ChatGPT, Codex и Cursor. | [Подключить бесплатный BotSpot MCP](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=split_table_mcp) |

## Почему LumiBot

- **Встроенные торговые ИИ-агенты:** исследуют данные, рассуждают и выставляют заявки по вашим инструкциям.
- **Сначала бэктест, затем торговля:** проверяйте решения ИИ и правила Python на истории с графиками, сделками и журналами.
- **Одна стратегия для бэктеста и торговли:** сохраняйте класс стратегии, меняя источник данных и конфигурацию запуска с брокером.
- **Разные классы активов:** акции, опционы, фьючерсы, валюты, криптовалюты и рынки прогнозов в зависимости от [поддерживаемого брокера](https://lumibot.lumiwealth.com/brokers.all.html).
- **Бесплатные фундаментальные данные:** отчёты о прибылях и убытках, балансы и денежные потоки из отчётов SEC и готовые показатели (P/E, маржа, рост) в том виде, в каком они были известны на каждую дату. Бэктесты не видят будущего. [Фундаментальные данные](https://lumibot.lumiwealth.com/fundamentals.html).
- **Решение доходит до брокера.** Просматривайте заявки, исполнения и записи решений. [Как устроено исполнение](https://lumibot.lumiwealth.com/execution_gap.html).

## Подключите ИИ-ассистента

**Создавайте быстрее с BotSpot MCP**

Используйте Claude, ChatGPT, Codex, Cursor, VS Code или другой MCP-совместимый ассистент. Ассистент для программирования помогает писать и проверять код; агенты внутри стратегии принимают торговые решения во время её выполнения.

BotSpot MCP предоставляет навыки разработки, бесплатные исследовательские данные, бэктесты с графиками, запуск в облаке по расписанию, сообщество, маркетплейс и подключение брокерских счетов. Подключение бесплатно; использование облачных функций зависит от тарифа.

**[Подключите ИИ-ассистента](https://botspot.trade/agents)**

Для локальной помощи с кодом доступны бесплатные [навыки LumiBot](https://github.com/Lumiwealth/lumibot-trading-skills). Инструменты исследования внутри стратегии описаны в [руководстве BotSpot MCP](https://lumibot.lumiwealth.com/botspot_mcp.html).

## Три способа создать стратегию

1. **[ИИ-стратегии](README.md#run-your-first-ai-backtest):** редактируйте инструкции торгового агента.
2. **[Стратегии на Python](README.md#backtest-a-strategy):** пишите правила на Python.
3. **[Гибридные стратегии](README.md#build-a-hybrid-strategy):** сочетайте правила Python и решения ИИ.

## Начало работы

Нужен Python 3.10 или новее. Запустите пример бэктеста на бесплатных дневных данных:

```bash
pip install lumibot
lumibot demo
```

Для ИИ-примеров нужны учётные данные модели; вызовы могут быть платными. Для симуляции или реальной торговли нужны счёт и учётные данные брокера. См. [ИИ-пример](README.md#run-your-first-ai-backtest), [настройку CLI](https://lumibot.lumiwealth.com/cli.html) и [режимы запуска](https://lumibot.lumiwealth.com/strategy_run_modes.html). Бэктест не гарантирует будущие результаты.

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

## Изучите фреймворк

[Примеры Python](https://lumibot.lumiwealth.com/examples.html) · [ИИ-примеры](https://lumibot.lumiwealth.com/agents_examples.html) · [Strategy API](https://lumibot.lumiwealth.com/strategy_api_overview.html) · [Брокеры](https://lumibot.lumiwealth.com/brokers.all.html) · [Фундаментальные данные](https://lumibot.lumiwealth.com/fundamentals.html)

Торговля связана с риском потерь. Историческая симуляция не гарантирует доходность.
