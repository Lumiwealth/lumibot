<!-- entry-source-sha256: 7b008189adfb6bf46412cf6781c089ee7925def21b592c96eea0b2e90bcad9a3 -->

# LumiBot AI Trading

[English](README.md) · [中文](README.zh-CN.md) · **Español** · [Français](README.fr.md) · [Deutsch](README.de.md) · [日本語](README.ja.md) · [한국어](README.ko.md) · [Português](README.pt.md) · [Русский](README.ru.md)

**Crea agentes de trading con IA. Haz backtests. Opera con la misma estrategia.**

LumiBot es un framework de Python gratuito y de código abierto para crear bots de trading. Escribe reglas en Python, deja que los agentes de IA tomen decisiones o combina ambos. Ejecuta backtests históricos, revisa decisiones y operaciones y conecta un bróker para operar en simulado o en real.

**Documentación completa:** [lumibot.lumiwealth.com](https://lumibot.lumiwealth.com/?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_docs_link) · **Nube gestionada:** [BotSpot.trade](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_text_link) · **MCP:** [BotSpot para agentes de código](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_link) · **Competencia semanal gratuita (Gana $50):** [Únete gratis](https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=weekly_competition)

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

**Deja que Claude, ChatGPT o Codex construyan y prueben tus estrategias LumiBot.** Conecta BotSpot MCP gratis una vez para que Claude, ChatGPT, Codex, Cursor o VS Code escriban estrategias LumiBot válidas, ejecuten backtests en la nube con gráficos, consulten noticias y reportes de la SEC gratis y conecten tu bróker. El asistente ayuda con el código; los agentes dentro de la estrategia toman las decisiones de trading.

**[Conectar tu asistente de IA →](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_free)** · Conexión gratuita (el uso alojado depende del plan) · Local: [habilidades gratuitas de LumiBot](https://github.com/Lumiwealth/lumibot-trading-skills) · Investigación en estrategia: [guía de BotSpot MCP](https://lumibot.lumiwealth.com/botspot_mcp.html).

## Aloja y ejecuta tu estrategia 24/7

Ejecuta el mismo código LumiBot en tu terminal local para pruebas rápidas, en tu propio servidor con Render o Replit ([guía de alojamiento](https://lumibot.lumiwealth.com/deployment.html)) o en BotSpot Cloud sin mantener servidores, tareas cron ni renovaciones manuales de tokens de bróker.

**[Desplegar tu estrategia →](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot_cloud&utm_content=readme_hosting)** · [Guía completa de despliegue](https://lumibot.lumiwealth.com/deployment.html)

## Competencia semanal gratuita de trading con IA (Gana $50)

> **GANA $50 CADA SEMANA · ¿Crees que tu bot puede vencer al creador de LumiBot?**
>
> Participa en nuestra competencia semanal gratuita de trading con IA contra Rob Grzesik (creador de LumiBot) con tu propio bróker o una cuenta de práctica gratuita. Termina en el puesto #1 por encima del rendimiento semanal de Rob y llévate $50 en efectivo (el premio se acumula cuando nadie vence a Rob).
>
> | Formato | Cuentas elegibles | Premio | Costo |
> | :--- | :--- | :--- | :--- |
> | Clasificación semanal contra Rob Grzesik | Tu bróker o una cuenta de práctica gratuita | **$50** para el #1 que supere a Rob (premio acumulable) | **$0** (Gratis, sin tarjeta) |
>
> **[Participar gratis en la competencia →](https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=weekly_competition)**

## Explora el framework

[Ejemplos de Python](https://lumibot.lumiwealth.com/examples.html) · [Ejemplos de IA](https://lumibot.lumiwealth.com/agents_examples.html) · [Strategy API](https://lumibot.lumiwealth.com/strategy_api_overview.html) · [Brókers](https://lumibot.lumiwealth.com/brokers.all.html) · [Datos fundamentales](https://lumibot.lumiwealth.com/fundamentals.html) · [Alojamiento 24/7](https://lumibot.lumiwealth.com/deployment.html)

El trading implica riesgo y puede causar pérdidas. Una simulación histórica no garantiza rentabilidad.
