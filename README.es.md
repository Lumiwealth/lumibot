<!-- entry-source-sha256: a90ac4a788117470ee432a8163c75c4055e21d842920e4e6d3d56b9b6e610335 -->

# LumiBot AI Trading

[English](README.md) · [中文](README.zh-CN.md) · **Español** · [Français](README.fr.md) · [Deutsch](README.de.md) · [日本語](README.ja.md) · [한국어](README.ko.md) · [Português](README.pt.md) · [Русский](README.ru.md)

**Crea agentes de trading con IA. Haz backtests. Opera con la misma estrategia.**

LumiBot es un framework de Python gratuito y de código abierto para crear bots de trading. Escribe reglas en Python, deja que los agentes de IA tomen decisiones o combina ambos. Ejecuta backtests históricos, revisa decisiones y operaciones y conecta un bróker para operar en simulado o en real.

**Competencia semanal gratuita (Gana $50):** [Únete gratis](https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=weekly_competition&utm_content=readme_top_competition) · **Documentación completa:** [lumibot.lumiwealth.com](https://lumibot.lumiwealth.com/?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_docs_link) · **Nube gestionada:** [BotSpot.trade](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_text_link) · **MCP:** [BotSpot para agentes de código](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_link)

> **Muy recomendado: conecta el [BotSpot MCP gratuito](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_free).** Da a Claude, Codex, Antigravity, Cursor, VS Code o ChatGPT habilidades para crear estrategias de LumiBot, noticias, datos económicos y reportes SEC gratis, backtests en la nube con gráficos, despliegues programados 24/7, comunidad, marketplace y conexión de bróker en 1 clic. También dota a los agentes de IA de LumiBot de herramientas de investigación en vivo (`lumibot connect botspot`). [Por qué conectarlo](https://lumibot.lumiwealth.com/botspot_mcp.html?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_why#why-botspot-mcp)

Este es un resumen localizado del README en inglés y de la página principal de la documentación. El código completo está en el [README en inglés](README.md) y la [documentación](https://lumibot.lumiwealth.com/).

## Por qué LumiBot

- **Trading nativo con IA:** los agentes investigan, razonan y envían órdenes a partir de tus instrucciones.
- **Backtest antes de operar:** evalúa decisiones de IA y reglas de Python con datos históricos, gráficos, operaciones y registros.
- **La misma estrategia para backtesting y trading:** conserva la clase de estrategia; cambia la fuente de datos y la configuración del bróker.
- **Varias clases de activos:** acciones, opciones, futuros, divisas, cripto y mercados de predicción, según los [brókers compatibles](https://lumibot.lumiwealth.com/brokers.all.html).
- **Datos fundamentales gratis:** estados de resultados, balances y flujo de caja de los informes de la SEC, y ratios listos (PER, márgenes, crecimiento) tal como se conocían en cada fecha. Los backtests no ven el futuro. [Datos fundamentales](https://lumibot.lumiwealth.com/fundamentals.html).
- **La decisión llega a un bróker.** Revisa las órdenes, las ejecuciones y los registros de decisiones. [Cómo funciona la ejecución](https://lumibot.lumiwealth.com/execution_gap.html).

## Tres formas de crear una estrategia

1. **[Estrategias nativas de IA](README.md#run-your-first-ai-backtest):** escribe prompts para agentes de trading que investigan mercados y envían órdenes.
2. **[Estrategias de Python](README.md#backtest-a-strategy):** escribe reglas deterministas, indicadores y filtros fundamentales de la SEC en Python.
3. **[Estrategias híbridas](README.md#build-a-hybrid-strategy):** combina señales y gestión de riesgo en Python con revisiones de IA.

## Primeros pasos

Necesitas Python 3.10 o posterior. Ejecuta un backtest de ejemplo con datos diarios gratuitos:

```bash
pip install lumibot
lumibot demo
```

Los ejemplos de IA requieren credenciales del modelo; las llamadas pueden tener coste. Operar en simulado o en real requiere una cuenta y credenciales del bróker. Consulta el [ejemplo de IA](README.md#run-your-first-ai-backtest), la [configuración de la CLI](https://lumibot.lumiwealth.com/cli.html) y los [modos de ejecución](https://lumibot.lumiwealth.com/strategy_run_modes.html). Un backtest no garantiza resultados futuros.

## Competencia semanal gratuita de trading con IA (Gana $50)

> **GANA $50 CADA SEMANA · ¿Puedes vencerme en trading con IA esta semana?**
>
> Opera en vivo contra Rob Grzesik (creador de LumiBot) con tu bróker o una cuenta de práctica gratuita. Supera mi rendimiento semanal y gana $50 en efectivo (el premio sube $50 si nadie vence a Rob).
>
> | Formato | Cuentas elegibles | Premio | Costo |
> | :--- | :--- | :--- | :--- |
> | Clasificación semanal contra Rob Grzesik | Tu bróker o una cuenta de práctica gratuita | **$50** para el #1 que supere a Rob (sube $50 si nadie gana) | **$0** (Gratis, sin tarjeta) |
>
> **[Unirse gratis a la competencia →](https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=weekly_competition&utm_content=readme_competition_card_cta)**
>
> *No se requiere compra. Abierto a participantes elegibles de 18+. Nulo donde esté prohibido. Patrocinado por Lumiwealth, Inc. Reglas Oficiales, Términos de Servicio y Divulgaciones de Riesgo: [https://botspot.trade/terms](https://botspot.trade/terms?utm_source=github&utm_medium=readme&utm_campaign=weekly_competition&utm_content=readme_competition_terms).*

## Conecta tu asistente de IA y dale superpoderes a tus agentes

**Dale superpoderes a tus agentes de LumiBot con BotSpot MCP.** Conecta el BotSpot MCP gratuito una vez en Claude, Codex y Antigravity (y también en Cursor, VS Code o ChatGPT web y móvil sin instalación local) para obtener datos de mercado e informes de la SEC gratis, backtests en la nube con Spot Charts, seguimiento de órdenes en vivo y conexión con tu bróker en 1 clic.

![BotSpot MCP para Claude, Codex, Antigravity y agentes de LumiBot](https://raw.githubusercontent.com/Lumiwealth/lumibot/dev/docs/assets/docs-cards/banner-botspot-mcp.png)

**[Conectar MCP gratis →](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=readme_mcp_card_cta)** · Conexión gratuita (el uso alojado depende del plan) · Local: [habilidades gratuitas de LumiBot](https://github.com/Lumiwealth/lumibot-trading-skills) · Investigación en estrategia: [guía de BotSpot MCP](https://lumibot.lumiwealth.com/botspot_mcp.html)

Para añadir herramientas de investigación directamente en tu estrategia Python, ejecuta este comando en la carpeta del proyecto (o dile a Claude Code, Codex, Antigravity o Cursor: «Conecta este proyecto LumiBot a BotSpot MCP»):

```bash
lumibot connect botspot
```

[BotSpot MCP → LumiBot](README.md#strategy-botspot-research)

## Aloja y ejecuta tu estrategia 24/7

**Despliega tu LumiBot 24/7 en segundos, más barato que un VPS dedicado.** Sube tu estrategia LumiBot exacta y ponla en marcha al instante con datos de mercado integrados, renovación automática de tokens del bróker, seguimiento de órdenes en vivo y alertas, o alójala tú mismo en Render o Replit ([guía de alojamiento](https://lumibot.lumiwealth.com/deployment.html)).

**[Desplegar mi bot →](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot_cloud&utm_content=readme_hosting)** · [Guía completa de despliegue](https://lumibot.lumiwealth.com/deployment.html)

## Explora el framework

[Ejemplos de Python](https://lumibot.lumiwealth.com/examples.html) · [Ejemplos de IA](https://lumibot.lumiwealth.com/agents_examples.html) · [Strategy API](https://lumibot.lumiwealth.com/strategy_api_overview.html) · [Brókers](https://lumibot.lumiwealth.com/brokers.all.html) · [Datos fundamentales](https://lumibot.lumiwealth.com/fundamentals.html) · [Alojamiento 24/7](https://lumibot.lumiwealth.com/deployment.html)

Software de código abierto bajo licencia GNU GPL v3 (tal cual, sin garantía), solo para fines educativos y herramientas de software, no asesoramiento de inversión. Lumiwealth, Inc. no es un asesor de inversiones registrado, bróker ni asesor de materias primas. El trading implica un riesgo sustancial de pérdida; los backtests y resultados históricos son hipotéticos (17 CFR 4.41) y no garantizan rendimientos futuros. Términos y riesgos: [https://botspot.trade/terms](https://botspot.trade/terms?utm_source=github&utm_medium=readme&utm_campaign=lumibot_ai_trading&utm_content=readme_disclaimer_terms).
