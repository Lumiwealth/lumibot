<!-- entry-source-sha256: ec685211444f4d813ffe1171d9d957ec0dcfaa4bf6abdef87ee163c8c83d2633 -->

# LumiBot AI Trading

[English](README.md) · [中文](README.zh-CN.md) · **Español** · [Français](README.fr.md) · [Deutsch](README.de.md) · [日本語](README.ja.md) · [한국어](README.ko.md) · [Português](README.pt.md) · [Русский](README.ru.md)

**Crea agentes de trading con IA. Haz backtests. Opera con la misma estrategia.**

LumiBot es un framework de Python gratuito y de código abierto para crear bots de trading. Escribe reglas en Python, deja que los agentes de IA tomen decisiones o combina ambos. Ejecuta backtests históricos, revisa decisiones y operaciones y conecta un bróker para operar en simulado o en real.

**Competencia semanal gratuita (Gana $50):** [Únete gratis](https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=weekly_competition) · **Documentación completa:** [lumibot.lumiwealth.com](https://lumibot.lumiwealth.com/?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_docs_link) · **Nube gestionada:** [BotSpot.trade](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_text_link) · **MCP:** [BotSpot para agentes de código](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_link)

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
> Opera en vivo contra Rob Grzesik (creador de LumiBot) con tu bróker o una cuenta de práctica gratuita. Supera mi rendimiento semanal y gana $50 en efectivo (los premios no reclamados se acumulan).
>
> | Formato | Cuentas elegibles | Premio | Costo |
> | :--- | :--- | :--- | :--- |
> | Clasificación semanal contra Rob Grzesik | Tu bróker o una cuenta de práctica gratuita | **$50** para el #1 que supere a Rob (premio acumulable) | **$0** (Gratis, sin tarjeta) |
>
> **[Unirse gratis a la competencia →](https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=weekly_competition)**
>
> *No se requiere compra. Abierto a participantes elegibles de 18+. Nulo donde esté prohibido. Patrocinado por Lumiwealth, Inc. Reglas Oficiales, Términos de Servicio y Divulgaciones de Riesgo: [https://botspot.trade/terms](https://botspot.trade/terms).*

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

## Conecta tu asistente de IA

**Convierte a Claude, ChatGPT o Codex en tu creador de bots de trading.** Conecta BotSpot MCP gratis en 60 segundos con Claude, ChatGPT, Codex, Cursor o VS Code. Tu asistente escribe código LumiBot, ejecuta backtests en la nube, consulta informes de la SEC y conecta tu bróker. El asistente escribe el código; los agentes dentro de la estrategia deciden al operar.

**[Conectar MCP gratis →](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_free)** · Conexión gratuita (el uso alojado depende del plan) · Local: [habilidades gratuitas de LumiBot](https://github.com/Lumiwealth/lumibot-trading-skills) · Investigación en estrategia: [guía de BotSpot MCP](https://lumibot.lumiwealth.com/botspot_mcp.html).

## Aloja y ejecuta tu estrategia 24/7

**Cierra tu portátil. Tu LumiBot sigue operando 24/7.** Sube el mismo código LumiBot que escribiste en local y nosotros nos encargamos de servidores, horarios, sesiones de bróker, alertas en vivo e interruptores de emergencia, o alójalo tú mismo en Render o Replit ([guía de alojamiento](https://lumibot.lumiwealth.com/deployment.html)).

**[Desplegar mi bot →](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot_cloud&utm_content=readme_hosting)** · [Guía completa de despliegue](https://lumibot.lumiwealth.com/deployment.html)

## Explora el framework

[Ejemplos de Python](https://lumibot.lumiwealth.com/examples.html) · [Ejemplos de IA](https://lumibot.lumiwealth.com/agents_examples.html) · [Strategy API](https://lumibot.lumiwealth.com/strategy_api_overview.html) · [Brókers](https://lumibot.lumiwealth.com/brokers.all.html) · [Datos fundamentales](https://lumibot.lumiwealth.com/fundamentals.html) · [Alojamiento 24/7](https://lumibot.lumiwealth.com/deployment.html)

Software de código abierto bajo licencia GNU GPL v3 (tal cual, sin garantía), solo para fines educativos y herramientas de software, no asesoramiento de inversión. Lumiwealth, Inc. no es un asesor de inversiones registrado, bróker ni asesor de materias primas. El trading implica un riesgo sustancial de pérdida; los backtests y resultados históricos son hipotéticos (17 CFR 4.41) y no garantizan rendimientos futuros. Términos y riesgos: [https://botspot.trade/terms](https://botspot.trade/terms).
