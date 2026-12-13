<!-- entry-source-sha256: ffa0bda516b1ca5df928f8b7c4c50194f17f702f7d19c869800eea67fe64e25a -->

# LumiBot AI Trading

[English](README.md) · [中文](README.zh-CN.md) · **Español** · [Français](README.fr.md) · [Deutsch](README.de.md) · [日本語](README.ja.md) · [한국어](README.ko.md) · [Português](README.pt.md) · [Русский](README.ru.md)

**Crea agentes de trading con IA. Haz backtests. Opera con la misma estrategia.**

LumiBot es un framework de Python gratuito y de código abierto para crear bots de trading. Escribe reglas en Python, deja que los agentes de IA tomen decisiones o combina ambos. Ejecuta backtests históricos, revisa decisiones y operaciones y conecta un bróker para operar en simulado o en real.

**Documentación completa:** [lumibot.lumiwealth.com](https://lumibot.lumiwealth.com/?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_docs_link) · **Nube gestionada:** [BotSpot.trade](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_text_link) · **MCP:** [BotSpot para agentes de código](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_link) · **Sesión en vivo gratuita:** [AI Trading Challenge](https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_challenge_link)

Este es un resumen localizado del README en inglés y de la página principal de la documentación. El código completo está en el [README en inglés](README.md) y la [documentación](https://lumibot.lumiwealth.com/).

## Mira la repetición de la sesión en vivo de la semana pasada

<p align="center">
  <a href="https://www.youtube.com/watch?v=iLnG8AQvjLM">
    <img src="https://i.ytimg.com/vi/iLnG8AQvjLM/maxresdefault.jpg" alt="Mira a Rob Grzesik construir y operar con LumiBot en vivo" width="560">
  </a>
</p>

<p align="center">
  <a href="https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=video_preview"><strong>Reservar un lugar gratis</strong></a>
  &nbsp;&middot;&nbsp;
  <a href="https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=split_table_mcp"><strong>Conectar BotSpot MCP gratis</strong></a>
  &nbsp;&middot;&nbsp;
  <a href="https://www.youtube.com/watch?v=iLnG8AQvjLM">Ver la repetición de 53 minutos en YouTube</a>
</p>

| Camino | Qué obtienes | Empieza aquí |
| --- | --- | --- |
| **Construcción semanal en vivo gratuita (AI Trading Challenge)** | Mira a Rob Grzesik (creador de LumiBot) construir, probar y revisar una estrategia de trading con IA en vivo por Zoom cada semana. Gratis, sin tarjeta de crédito. | [Reservar un lugar gratis](https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=split_table_challenge) |
| **BotSpot Cloud & MCP** | Backtests alojados, datos de la SEC y de mercado, ejecución programada en la nube y MCP para Claude, ChatGPT, Codex y Cursor. | [Conectar BotSpot MCP gratis](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=split_table_mcp) |

## Por qué LumiBot

- **Trading nativo con IA:** los agentes investigan, razonan y envían órdenes a partir de tus instrucciones.
- **Backtest antes de operar:** evalúa decisiones de IA y reglas de Python con datos históricos, gráficos, operaciones y registros.
- **La misma estrategia para backtesting y trading:** conserva la clase de estrategia; cambia la fuente de datos y la configuración del bróker.
- **Varias clases de activos:** acciones, opciones, futuros, divisas, cripto y mercados de predicción, según los [brókers compatibles](https://lumibot.lumiwealth.com/brokers.all.html).
- **Datos fundamentales gratis:** estados de resultados, balances y flujo de caja de los informes de la SEC, y ratios listos (PER, márgenes, crecimiento) tal como se conocían en cada fecha. Los backtests no ven el futuro. [Datos fundamentales](https://lumibot.lumiwealth.com/fundamentals.html).
- **La decisión llega a un bróker.** Revisa las órdenes, las ejecuciones y los registros de decisiones. [Cómo funciona la ejecución](https://lumibot.lumiwealth.com/execution_gap.html).

## Conecta tu asistente de IA

**Construye más rápido con BotSpot MCP**

Usa Claude, ChatGPT, Codex, Cursor, VS Code u otro asistente compatible con MCP. El asistente de programación ayuda a crear y probar el código; los agentes dentro de la estrategia toman las decisiones durante su ejecución.

BotSpot MCP ofrece habilidades de desarrollo, datos de investigación gratuitos, backtests con gráficos, alojamiento programado, comunidad, marketplace y conexión de cuentas de bróker. Conectarse es gratis; el uso alojado depende del plan.

**[Conecta tu asistente de IA](https://botspot.trade/agents)**

Para ayuda local de programación, instala las [habilidades gratuitas de LumiBot](https://github.com/Lumiwealth/lumibot-trading-skills). Para herramientas de investigación dentro de la estrategia, consulta la [guía de BotSpot MCP](https://lumibot.lumiwealth.com/botspot_mcp.html).

## Tres formas de crear una estrategia

1. **[Estrategias nativas de IA](README.md#run-your-first-ai-backtest):** edita los prompts del agente de trading.
2. **[Estrategias de Python](README.md#backtest-a-strategy):** escribe las reglas en Python.
3. **[Estrategias híbridas](README.md#build-a-hybrid-strategy):** combina reglas de Python y decisiones de IA.

## Primeros pasos

Necesitas Python 3.10 o posterior. Ejecuta un backtest de ejemplo con datos diarios gratuitos:

```bash
pip install lumibot
lumibot demo
```

Los ejemplos de IA requieren credenciales del modelo; las llamadas pueden tener coste. Operar en simulado o en real requiere una cuenta y credenciales del bróker. Consulta el [ejemplo de IA](README.md#run-your-first-ai-backtest), la [configuración de la CLI](https://lumibot.lumiwealth.com/cli.html) y los [modos de ejecución](https://lumibot.lumiwealth.com/strategy_run_modes.html). Un backtest no garantiza resultados futuros.

## Dale superpoderes a tus agentes, gratis

Conecta BotSpot MCP a tu estrategia LumiBot: datos económicos, noticias, documentos de la SEC, estrategias del Marketplace y conocimiento de la comunidad.

![Dale superpoderes a tus agentes, gratis](https://raw.githubusercontent.com/Lumiwealth/lumibot/dev/docs/assets/readme/botspot_mcp_superpowers.png)

¿Tu asistente ya está conectado a BotSpot? Dile: «Conecta este proyecto LumiBot a BotSpot MCP». Puede crear la clave API y guardar la configuración por ti.

**[Conecta tus agentes](https://lumibot.lumiwealth.com/botspot_mcp.html)**

Ejecuta este comando desde la carpeta de la estrategia, inicia sesión y aprueba la conexión; después vuelve a ejecutar la estrategia. La configuración se guarda en el archivo `.env` del proyecto y LumiBot añade automáticamente las herramientas al crear el agente. Indica en `system_prompt` qué debe investigar y pide fuentes, fechas y limitaciones de los datos históricos.

```bash
lumibot connect botspot
```

[BotSpot MCP → LumiBot](README.md#strategy-botspot-research)

## Explora el framework

[Ejemplos de Python](https://lumibot.lumiwealth.com/examples.html) · [Ejemplos de IA](https://lumibot.lumiwealth.com/agents_examples.html) · [Strategy API](https://lumibot.lumiwealth.com/strategy_api_overview.html) · [Brókers](https://lumibot.lumiwealth.com/brokers.all.html) · [Datos fundamentales](https://lumibot.lumiwealth.com/fundamentals.html)

El trading implica riesgo y puede causar pérdidas. Una simulación histórica no garantiza rentabilidad.
