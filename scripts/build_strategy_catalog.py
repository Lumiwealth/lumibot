"""Maintain educational draft data and render its human-readable reference.

No entry signals, trading logic, claimed research results or broker qualification.
"""

import json
from pathlib import Path

from quant_lab.strategies.registry import StrategyDefinition, StrategyRegistry

BASE = "https://www.optionseducation.org/strategies/all-strategies/"


def leg(side, right, strike="selected", expiry="same", ratio=1):
    return dict(
        asset_class="option",
        side=side,
        right=right,
        ratio=ratio,
        strike_role=strike,
        expiration_role=expiry,
    )


def stock(side="long"):
    return dict(
        asset_class="equity",
        side=side,
        ratio=100,
        strike_role="not applicable",
        expiration_role="no expiry; 100 shares illustrative for standard deliverable",
    )


def build():
    definitions = []

    def add(
        identity,
        name,
        category,
        bias,
        vol,
        legs,
        description,
        profit,
        loss,
        expiry,
        greeks,
        reference,
        portfolio="Must fit portfolio exposure and funding limits.",
        risk="defined",
    ):
        regimes = {
            "bullish": ["uptrend"],
            "bearish": ["downtrend"],
            "neutral": ["range_bound"],
            "dynamic": ["variable"],
        }[bias]
        if category == "volatility":
            regimes = ["large_move"] if vol == "long" else ["term_structure"]
        definitions.append(
            dict(
                strategy_id=identity,
                version="0.1.0",
                name=name,
                category=category,
                description=description,
                asset_classes=sorted({x["asset_class"] for x in legs}),
                legs=legs,
                leg_count=len(legs),
                market_regimes=regimes,
                directional_bias=bias,
                volatility_exposure=vol,
                risk_type=risk,
                entry_conditions=[
                    "Research hypothesis: " + description,
                    "Entry thresholds, sizing and evidence remain unvalidated.",
                ],
                exit_conditions=[
                    "Reassess when thesis fails, liquidity changes or risk limits bind.",
                    "Define tested exit and exercise policy before any implementation.",
                ],
                expiration_requirements=expiry,
                contract_selection="Resolve deliverables, strike ordering, tenor and liquidity; "
                "numeric delta/DTE/IV thresholds require future validation.",
                maximum_profit=profit,
                maximum_loss=loss,
                greeks_exposure=greeks,
                liquidity_requirements="Require fresh two-sided quotes and adequate size; "
                "set tested spread, volume and open-interest limits.",
                assignment_expiration_risks="American shorts can be assigned early; exercise, "
                "dividends, pin risk and funding need explicit handling. "
                "Long options may auto-exercise; avoid unintended delivery.",
                portfolio_compatibility=portfolio,
                references=[reference if reference.startswith("https") else BASE + reference],
                validation_status="draft",
                execution_eligible=False,
                supported_brokers=[],
                candidate_brokers=["alpaca"],
            )
        )

    add(
        "long_call",
        "Long call",
        "directional",
        "bullish",
        "long",
        [leg("long", "call")],
        "Buy a call for upward exposure.",
        "Unbounded upside in the idealized expiry payoff.",
        "Premium paid plus costs.",
        "One expiry after the research horizon.",
        "Positive delta/gamma/vega; usually negative theta.",
        "long-call",
    )
    add(
        "long_put",
        "Long put",
        "directional",
        "bearish",
        "long",
        [leg("long", "put")],
        "Buy a put for downward exposure.",
        "Strike less premium per share if stock reaches zero.",
        "Premium paid plus costs.",
        "One expiry after the research horizon.",
        "Negative delta; positive gamma/vega; usually negative theta.",
        "long-put",
    )
    for identity, name, bias, right, sides, credit, reference in [
        (
            "bull_call_spread",
            "Bull call spread",
            "bullish",
            "call",
            ["long", "short"],
            False,
            "bull-call-spread-debit-call-spread",
        ),
        (
            "bull_put_spread",
            "Bull put spread",
            "bullish",
            "put",
            ["long", "short"],
            True,
            "bull-put-spread-credit-put-spread",
        ),
        (
            "bear_call_spread",
            "Bear call spread",
            "bearish",
            "call",
            ["short", "long"],
            True,
            "bear-call-spread-credit-call-spread",
        ),
        (
            "bear_put_spread",
            "Bear put spread",
            "bearish",
            "put",
            ["short", "long"],
            False,
            "bear-put-spread",
        ),
    ]:
        add(
            identity,
            name,
            "directional",
            bias,
            "mixed",
            [leg(sides[0], right, "lower"), leg(sides[1], right, "higher")],
            "Pair equal-size options at ordered strikes for bounded directional exposure.",
            "Net credit." if credit else "Strike width less net debit.",
            "Strike width less credit, plus costs." if credit else "Net debit plus costs.",
            "Same expiry, underlying and deliverables; strike ordering is essential.",
            f"{bias.title()} delta; net gamma/vega/theta depend on spot and tenor.",
            reference,
        )
    add(
        "iron_condor",
        "Iron condor (short premium)",
        "neutral",
        "neutral",
        "short",
        [
            leg("long", "put", "lowest"),
            leg("short", "put", "lower inner"),
            leg("short", "call", "upper inner"),
            leg("long", "call", "highest"),
        ],
        "Combine a put credit spread and call credit spread around a range.",
        "Net credit.",
        "Wider wing less net credit, plus costs.",
        "Same expiry; ordered nonoverlapping wings.",
        "Near-neutral initial delta; generally short gamma/vega near the center.",
        "short-condor",
    )
    add(
        "iron_butterfly",
        "Iron butterfly (short premium)",
        "neutral",
        "neutral",
        "short",
        [
            leg("long", "put", "lower wing"),
            leg("short", "put", "body"),
            leg("short", "call", "body"),
            leg("long", "call", "upper wing"),
        ],
        "Sell a straddle and buy protective wings.",
        "Net credit at body strike.",
        "Wider wing less credit, plus costs.",
        "Same expiry and center strike for short options.",
        "Usually short gamma/vega near body; delta changes with spot.",
        "short-iron-butterfly",
    )
    for short in (False, True):
        add(
            "short_butterfly" if short else "long_butterfly",
            "Short call butterfly" if short else "Long call butterfly",
            "neutral",
            "neutral",
            "long" if short else "short",
            [
                leg("short" if short else "long", "call", "lower"),
                leg("long" if short else "short", "call", "body", ratio=2),
                leg("short" if short else "long", "call", "higher"),
            ],
            "Reverse a 1:-2:1 call butterfly to favor a move."
            if short
            else "Use a 1:-2:1 call butterfly to target the body strike.",
            "Credit outside wings." if short else "Wing width less debit at body.",
            "Wing width less credit, plus costs." if short else "Net debit plus costs.",
            "Same expiry; equally spaced strikes. Three distinct legs, four contracts.",
            "Gamma/vega/theta change across strikes; sign descriptions apply near body.",
            "short-call-butterfly" if short else "long-call-butterfly",
        )
    add(
        "long_straddle",
        "Long straddle",
        "volatility",
        "neutral",
        "long",
        [leg("long", "call", "body"), leg("long", "put", "body")],
        "Buy a call and put at one strike to seek a large move.",
        "Unbounded call-side upside; put-side payoff bounded by zero stock price.",
        "Combined premium plus costs.",
        "Same strike and expiry.",
        "Positive gamma/vega; negative theta; delta not necessarily zero.",
        "long-straddle",
    )
    add(
        "long_strangle",
        "Long strangle",
        "volatility",
        "neutral",
        "long",
        [leg("long", "put", "lower"), leg("long", "call", "higher")],
        "Buy out-of-the-money call and put to seek a sufficiently large move.",
        "Unbounded call-side upside; bounded put-side payoff.",
        "Combined premium plus costs.",
        "Same expiry; put strike below call strike.",
        "Positive gamma/vega; usually negative theta.",
        "long-strangle-long-combination",
    )
    add(
        "calendar_spread",
        "Long call calendar",
        "volatility",
        "neutral",
        "mixed",
        [leg("short", "call", "same", "near"), leg("long", "call", "same", "far")],
        "Sell near-term and buy farther-term call at one strike.",
        "No single terminal bound without a valuation and exit policy.",
        "Initial debit for intact managed spread; exercise and funding can add costs.",
        "Far expiry strictly after near expiry; manage before near exercise.",
        "Term-vega, gamma and theta depend on both maturities.",
        "long-call-calendar-spread-call-horizontal",
    )
    add(
        "diagonal_spread",
        "Long call diagonal",
        "volatility",
        "bullish",
        "mixed",
        [leg("long", "call", "lower", "far"), leg("short", "call", "higher", "near")],
        "Use different call strikes and expirations for directional term exposure.",
        "Path and exit dependent across expirations.",
        "Net debit for intact managed spread; exercise and funding can add costs.",
        "Far long expiry after near short expiry; long strike below short strike.",
        "Delta and term-vega depend on both strikes and maturities.",
        "https://www.fidelity.com/learning-center/investment-products/options/"
        "options-strategy-guide/long-diagonal-spread-calls",
    )
    add(
        "covered_call",
        "Covered call",
        "income_hedging",
        "bullish",
        "short",
        [stock(), leg("short", "call")],
        "Own deliverable shares and sell a call against them.",
        "Strike less stock cost basis plus premium, per share.",
        "Stock cost basis less premium if stock goes to zero, plus costs.",
        "One call expiry; shares must cover actual contract deliverables.",
        "Positive net delta, short option gamma/vega.",
        "covered-call-buy-write",
        portfolio="Requires fully owned deliverable shares; caps stock upside.",
    )
    add(
        "cash_secured_put",
        "Cash-secured put",
        "income_hedging",
        "bullish",
        "short",
        [leg("short", "put")],
        "Sell a put with cash reserved for assignment.",
        "Net premium.",
        "Strike less premium per share at zero stock price, plus costs.",
        "One expiry; reserve full exercise funding for actual deliverables.",
        "Positive delta; short gamma/vega; generally positive theta.",
        "cash-secured-put",
        portfolio="Cash must cover exercise obligation; stock ownership after assignment allowed.",
    )
    add(
        "protective_put",
        "Protective put",
        "income_hedging",
        "bullish",
        "long",
        [stock(), leg("long", "put")],
        "Add a put to hedge owned shares.",
        "Unbounded stock upside less put cost.",
        "Stock basis plus put premium less strike per covered share, plus costs.",
        "Put coverage expires; match actual deliverables.",
        "Reduced positive delta; long option gamma/vega.",
        "protective-put-married-put",
        portfolio="Requires shares and hedge premium budget; protection has an expiry.",
    )
    add(
        "collar",
        "Collar",
        "income_hedging",
        "bullish",
        "mixed",
        [stock(), leg("long", "put", "lower"), leg("short", "call", "higher")],
        "Hold shares, buy downside put and sell an upside call.",
        "Call strike less share basis less net option debit.",
        "Share basis plus net option debit less put strike, plus costs.",
        "Same option expiry; match deliverables; put strike below call strike.",
        "Reduced delta; net gamma/vega/theta vary with strikes.",
        "collar-protective-collar",
        portfolio="Requires owned shares; exchanges upside for downside protection.",
    )
    add(
        "delta_hedging",
        "Delta hedging policy",
        "income_hedging",
        "dynamic",
        "mixed",
        [leg("long", "call", "existing option exposure"), stock("dynamic")],
        "Adjust shares against measured option delta; this is a policy, not a static payoff.",
        "No fixed maximum; depends on option inventory and hedge path.",
        "No universal bound; gaps, costs, stale Greeks and rebalancing can produce losses.",
        "Match hedge horizon to inventory; define rebalance and exercise rules.",
        "Targets portfolio delta; leaves gamma, vega and jump risk.",
        "https://www.optionseducation.org/advancedconcepts/delta",
        risk="path_dependent",
    )
    add(
        "leaps",
        "LEAPS (representative long call)",
        "income_hedging",
        "bullish",
        "long",
        [leg("long", "call", "selected", "long-dated")],
        "LEAPS is a long-dated option category; this draft specifies a long call only.",
        "Unbounded for this long-call variant.",
        "Premium paid plus costs for long-call variant.",
        "Verify actual long-term listed expiry; tenor alone is not a complete strategy.",
        "Positive delta/gamma/vega; material rate and long-horizon volatility sensitivity.",
        "https://www.optionseducation.org/optionsoverview/leaps-strategies",
    )
    registry = StrategyRegistry(definitions)
    folder = Path("quant_lab/strategies")
    folder.joinpath("catalog.json").write_text(
        json.dumps([d.model_dump(mode="json") for d in registry.definitions], indent=2) + "\n"
    )
    folder.joinpath("strategy.schema.json").write_text(
        json.dumps(StrategyDefinition.model_json_schema(), indent=2) + "\n"
    )
    lines = [
        "# Strategy knowledge base",
        "Educational draft definitions; no executable strategies.",
        "",
        "Last Updated: 2026-12-19",
        "Status: Draft / unvalidated",
        "Audience: Researchers and platform contributors",
        "",
        "## Overview",
        "",
        "All 20 definitions are draft, execution-ineligible and broker-unqualified. "
        "These are candidate research hypotheses, not entry recommendations or tested rules. "
        "Payoff summaries assume intact positions, appropriate deliverables and no friction; "
        "actual assignment, funding, costs and exercise can change realized losses.",
        "",
        "Leg counts refer to distinct configured instruments, including shares. "
        "Delta hedging is a dynamic policy; its listed legs are representative. "
        "LEAPS describes a tenor category; this entry selects only a long-call variant. "
        "No static payoff summary is a substitute for path and exercise validation.",
        "",
        "Schema: `quant_lab/strategies/strategy.schema.json`; "
        "source data: `catalog.json`; loader: `registry.py`.",
        "",
    ]
    for definition in registry.definitions:
        lines += [f"## {definition.name}", ""]
        for key, value in definition.model_dump(mode="json").items():
            if key == "references":
                value = ", ".join(f"[Supporting reference]({url})" for url in value)
            elif isinstance(value, (list, dict)):
                value = json.dumps(value)
            lines.append(f"- **{key}**: {value}")
        lines.append("")
    Path("docs/quant_platform/STRATEGIES.md").write_text("\n".join(lines))


if __name__ == "__main__":
    build()
