# Strategy knowledge base
Educational draft definitions; no executable strategies.

Last Updated: 2026-12-19
Status: Draft / unvalidated
Audience: Researchers and platform contributors

## Overview

All 20 definitions are draft, execution-ineligible and broker-unqualified. These are candidate research hypotheses, not entry recommendations or tested rules. Payoff summaries assume intact positions, appropriate deliverables and no friction; actual assignment, funding, costs and exercise can change realized losses.

Leg counts refer to distinct configured instruments, including shares. Delta hedging is a dynamic policy; its listed legs are representative. LEAPS describes a tenor category; this entry selects only a long-call variant. No static payoff summary is a substitute for path and exercise validation.

Schema: `quant_lab/strategies/strategy.schema.json`; source data: `catalog.json`; loader: `registry.py`.

## Long call

- **strategy_id**: long_call
- **version**: 0.1.0
- **name**: Long call
- **description**: Buy a call for upward exposure.
- **category**: directional
- **asset_classes**: ["option"]
- **legs**: [{"asset_class": "option", "side": "long", "right": "call", "ratio": 1, "strike_role": "selected", "expiration_role": "same"}]
- **leg_count**: 1
- **market_regimes**: ["uptrend"]
- **directional_bias**: bullish
- **volatility_exposure**: long
- **risk_type**: defined
- **entry_conditions**: ["Research hypothesis: Buy a call for upward exposure.", "Entry thresholds, sizing and evidence remain unvalidated."]
- **exit_conditions**: ["Reassess when thesis fails, liquidity changes or risk limits bind.", "Define tested exit and exercise policy before any implementation."]
- **expiration_requirements**: One expiry after the research horizon.
- **contract_selection**: Resolve deliverables, strike ordering, tenor and liquidity; numeric delta/DTE/IV thresholds require future validation.
- **maximum_profit**: Unbounded upside in the idealized expiry payoff.
- **maximum_loss**: Premium paid plus costs.
- **greeks_exposure**: Positive delta/gamma/vega; usually negative theta.
- **liquidity_requirements**: Require fresh two-sided quotes and adequate size; set tested spread, volume and open-interest limits.
- **assignment_expiration_risks**: American shorts can be assigned early; exercise, dividends, pin risk and funding need explicit handling. Long options may auto-exercise; avoid unintended delivery.
- **portfolio_compatibility**: Must fit portfolio exposure and funding limits.
- **references**: [Supporting reference](https://www.optionseducation.org/strategies/all-strategies/long-call)
- **validation_status**: draft
- **execution_eligible**: False
- **supported_brokers**: []
- **candidate_brokers**: ["alpaca"]

## Long put

- **strategy_id**: long_put
- **version**: 0.1.0
- **name**: Long put
- **description**: Buy a put for downward exposure.
- **category**: directional
- **asset_classes**: ["option"]
- **legs**: [{"asset_class": "option", "side": "long", "right": "put", "ratio": 1, "strike_role": "selected", "expiration_role": "same"}]
- **leg_count**: 1
- **market_regimes**: ["downtrend"]
- **directional_bias**: bearish
- **volatility_exposure**: long
- **risk_type**: defined
- **entry_conditions**: ["Research hypothesis: Buy a put for downward exposure.", "Entry thresholds, sizing and evidence remain unvalidated."]
- **exit_conditions**: ["Reassess when thesis fails, liquidity changes or risk limits bind.", "Define tested exit and exercise policy before any implementation."]
- **expiration_requirements**: One expiry after the research horizon.
- **contract_selection**: Resolve deliverables, strike ordering, tenor and liquidity; numeric delta/DTE/IV thresholds require future validation.
- **maximum_profit**: Strike less premium per share if stock reaches zero.
- **maximum_loss**: Premium paid plus costs.
- **greeks_exposure**: Negative delta; positive gamma/vega; usually negative theta.
- **liquidity_requirements**: Require fresh two-sided quotes and adequate size; set tested spread, volume and open-interest limits.
- **assignment_expiration_risks**: American shorts can be assigned early; exercise, dividends, pin risk and funding need explicit handling. Long options may auto-exercise; avoid unintended delivery.
- **portfolio_compatibility**: Must fit portfolio exposure and funding limits.
- **references**: [Supporting reference](https://www.optionseducation.org/strategies/all-strategies/long-put)
- **validation_status**: draft
- **execution_eligible**: False
- **supported_brokers**: []
- **candidate_brokers**: ["alpaca"]

## Bull call spread

- **strategy_id**: bull_call_spread
- **version**: 0.1.0
- **name**: Bull call spread
- **description**: Pair equal-size options at ordered strikes for bounded directional exposure.
- **category**: directional
- **asset_classes**: ["option"]
- **legs**: [{"asset_class": "option", "side": "long", "right": "call", "ratio": 1, "strike_role": "lower", "expiration_role": "same"}, {"asset_class": "option", "side": "short", "right": "call", "ratio": 1, "strike_role": "higher", "expiration_role": "same"}]
- **leg_count**: 2
- **market_regimes**: ["uptrend"]
- **directional_bias**: bullish
- **volatility_exposure**: mixed
- **risk_type**: defined
- **entry_conditions**: ["Research hypothesis: Pair equal-size options at ordered strikes for bounded directional exposure.", "Entry thresholds, sizing and evidence remain unvalidated."]
- **exit_conditions**: ["Reassess when thesis fails, liquidity changes or risk limits bind.", "Define tested exit and exercise policy before any implementation."]
- **expiration_requirements**: Same expiry, underlying and deliverables; strike ordering is essential.
- **contract_selection**: Resolve deliverables, strike ordering, tenor and liquidity; numeric delta/DTE/IV thresholds require future validation.
- **maximum_profit**: Strike width less net debit.
- **maximum_loss**: Net debit plus costs.
- **greeks_exposure**: Bullish delta; net gamma/vega/theta depend on spot and tenor.
- **liquidity_requirements**: Require fresh two-sided quotes and adequate size; set tested spread, volume and open-interest limits.
- **assignment_expiration_risks**: American shorts can be assigned early; exercise, dividends, pin risk and funding need explicit handling. Long options may auto-exercise; avoid unintended delivery.
- **portfolio_compatibility**: Must fit portfolio exposure and funding limits.
- **references**: [Supporting reference](https://www.optionseducation.org/strategies/all-strategies/bull-call-spread-debit-call-spread)
- **validation_status**: draft
- **execution_eligible**: False
- **supported_brokers**: []
- **candidate_brokers**: ["alpaca"]

## Bull put spread

- **strategy_id**: bull_put_spread
- **version**: 0.1.0
- **name**: Bull put spread
- **description**: Pair equal-size options at ordered strikes for bounded directional exposure.
- **category**: directional
- **asset_classes**: ["option"]
- **legs**: [{"asset_class": "option", "side": "long", "right": "put", "ratio": 1, "strike_role": "lower", "expiration_role": "same"}, {"asset_class": "option", "side": "short", "right": "put", "ratio": 1, "strike_role": "higher", "expiration_role": "same"}]
- **leg_count**: 2
- **market_regimes**: ["uptrend"]
- **directional_bias**: bullish
- **volatility_exposure**: mixed
- **risk_type**: defined
- **entry_conditions**: ["Research hypothesis: Pair equal-size options at ordered strikes for bounded directional exposure.", "Entry thresholds, sizing and evidence remain unvalidated."]
- **exit_conditions**: ["Reassess when thesis fails, liquidity changes or risk limits bind.", "Define tested exit and exercise policy before any implementation."]
- **expiration_requirements**: Same expiry, underlying and deliverables; strike ordering is essential.
- **contract_selection**: Resolve deliverables, strike ordering, tenor and liquidity; numeric delta/DTE/IV thresholds require future validation.
- **maximum_profit**: Net credit.
- **maximum_loss**: Strike width less credit, plus costs.
- **greeks_exposure**: Bullish delta; net gamma/vega/theta depend on spot and tenor.
- **liquidity_requirements**: Require fresh two-sided quotes and adequate size; set tested spread, volume and open-interest limits.
- **assignment_expiration_risks**: American shorts can be assigned early; exercise, dividends, pin risk and funding need explicit handling. Long options may auto-exercise; avoid unintended delivery.
- **portfolio_compatibility**: Must fit portfolio exposure and funding limits.
- **references**: [Supporting reference](https://www.optionseducation.org/strategies/all-strategies/bull-put-spread-credit-put-spread)
- **validation_status**: draft
- **execution_eligible**: False
- **supported_brokers**: []
- **candidate_brokers**: ["alpaca"]

## Bear call spread

- **strategy_id**: bear_call_spread
- **version**: 0.1.0
- **name**: Bear call spread
- **description**: Pair equal-size options at ordered strikes for bounded directional exposure.
- **category**: directional
- **asset_classes**: ["option"]
- **legs**: [{"asset_class": "option", "side": "short", "right": "call", "ratio": 1, "strike_role": "lower", "expiration_role": "same"}, {"asset_class": "option", "side": "long", "right": "call", "ratio": 1, "strike_role": "higher", "expiration_role": "same"}]
- **leg_count**: 2
- **market_regimes**: ["downtrend"]
- **directional_bias**: bearish
- **volatility_exposure**: mixed
- **risk_type**: defined
- **entry_conditions**: ["Research hypothesis: Pair equal-size options at ordered strikes for bounded directional exposure.", "Entry thresholds, sizing and evidence remain unvalidated."]
- **exit_conditions**: ["Reassess when thesis fails, liquidity changes or risk limits bind.", "Define tested exit and exercise policy before any implementation."]
- **expiration_requirements**: Same expiry, underlying and deliverables; strike ordering is essential.
- **contract_selection**: Resolve deliverables, strike ordering, tenor and liquidity; numeric delta/DTE/IV thresholds require future validation.
- **maximum_profit**: Net credit.
- **maximum_loss**: Strike width less credit, plus costs.
- **greeks_exposure**: Bearish delta; net gamma/vega/theta depend on spot and tenor.
- **liquidity_requirements**: Require fresh two-sided quotes and adequate size; set tested spread, volume and open-interest limits.
- **assignment_expiration_risks**: American shorts can be assigned early; exercise, dividends, pin risk and funding need explicit handling. Long options may auto-exercise; avoid unintended delivery.
- **portfolio_compatibility**: Must fit portfolio exposure and funding limits.
- **references**: [Supporting reference](https://www.optionseducation.org/strategies/all-strategies/bear-call-spread-credit-call-spread)
- **validation_status**: draft
- **execution_eligible**: False
- **supported_brokers**: []
- **candidate_brokers**: ["alpaca"]

## Bear put spread

- **strategy_id**: bear_put_spread
- **version**: 0.1.0
- **name**: Bear put spread
- **description**: Pair equal-size options at ordered strikes for bounded directional exposure.
- **category**: directional
- **asset_classes**: ["option"]
- **legs**: [{"asset_class": "option", "side": "short", "right": "put", "ratio": 1, "strike_role": "lower", "expiration_role": "same"}, {"asset_class": "option", "side": "long", "right": "put", "ratio": 1, "strike_role": "higher", "expiration_role": "same"}]
- **leg_count**: 2
- **market_regimes**: ["downtrend"]
- **directional_bias**: bearish
- **volatility_exposure**: mixed
- **risk_type**: defined
- **entry_conditions**: ["Research hypothesis: Pair equal-size options at ordered strikes for bounded directional exposure.", "Entry thresholds, sizing and evidence remain unvalidated."]
- **exit_conditions**: ["Reassess when thesis fails, liquidity changes or risk limits bind.", "Define tested exit and exercise policy before any implementation."]
- **expiration_requirements**: Same expiry, underlying and deliverables; strike ordering is essential.
- **contract_selection**: Resolve deliverables, strike ordering, tenor and liquidity; numeric delta/DTE/IV thresholds require future validation.
- **maximum_profit**: Strike width less net debit.
- **maximum_loss**: Net debit plus costs.
- **greeks_exposure**: Bearish delta; net gamma/vega/theta depend on spot and tenor.
- **liquidity_requirements**: Require fresh two-sided quotes and adequate size; set tested spread, volume and open-interest limits.
- **assignment_expiration_risks**: American shorts can be assigned early; exercise, dividends, pin risk and funding need explicit handling. Long options may auto-exercise; avoid unintended delivery.
- **portfolio_compatibility**: Must fit portfolio exposure and funding limits.
- **references**: [Supporting reference](https://www.optionseducation.org/strategies/all-strategies/bear-put-spread)
- **validation_status**: draft
- **execution_eligible**: False
- **supported_brokers**: []
- **candidate_brokers**: ["alpaca"]

## Iron condor (short premium)

- **strategy_id**: iron_condor
- **version**: 0.1.0
- **name**: Iron condor (short premium)
- **description**: Combine a put credit spread and call credit spread around a range.
- **category**: neutral
- **asset_classes**: ["option"]
- **legs**: [{"asset_class": "option", "side": "long", "right": "put", "ratio": 1, "strike_role": "lowest", "expiration_role": "same"}, {"asset_class": "option", "side": "short", "right": "put", "ratio": 1, "strike_role": "lower inner", "expiration_role": "same"}, {"asset_class": "option", "side": "short", "right": "call", "ratio": 1, "strike_role": "upper inner", "expiration_role": "same"}, {"asset_class": "option", "side": "long", "right": "call", "ratio": 1, "strike_role": "highest", "expiration_role": "same"}]
- **leg_count**: 4
- **market_regimes**: ["range_bound"]
- **directional_bias**: neutral
- **volatility_exposure**: short
- **risk_type**: defined
- **entry_conditions**: ["Research hypothesis: Combine a put credit spread and call credit spread around a range.", "Entry thresholds, sizing and evidence remain unvalidated."]
- **exit_conditions**: ["Reassess when thesis fails, liquidity changes or risk limits bind.", "Define tested exit and exercise policy before any implementation."]
- **expiration_requirements**: Same expiry; ordered nonoverlapping wings.
- **contract_selection**: Resolve deliverables, strike ordering, tenor and liquidity; numeric delta/DTE/IV thresholds require future validation.
- **maximum_profit**: Net credit.
- **maximum_loss**: Wider wing less net credit, plus costs.
- **greeks_exposure**: Near-neutral initial delta; generally short gamma/vega near the center.
- **liquidity_requirements**: Require fresh two-sided quotes and adequate size; set tested spread, volume and open-interest limits.
- **assignment_expiration_risks**: American shorts can be assigned early; exercise, dividends, pin risk and funding need explicit handling. Long options may auto-exercise; avoid unintended delivery.
- **portfolio_compatibility**: Must fit portfolio exposure and funding limits.
- **references**: [Supporting reference](https://www.optionseducation.org/strategies/all-strategies/short-condor)
- **validation_status**: draft
- **execution_eligible**: False
- **supported_brokers**: []
- **candidate_brokers**: ["alpaca"]

## Iron butterfly (short premium)

- **strategy_id**: iron_butterfly
- **version**: 0.1.0
- **name**: Iron butterfly (short premium)
- **description**: Sell a straddle and buy protective wings.
- **category**: neutral
- **asset_classes**: ["option"]
- **legs**: [{"asset_class": "option", "side": "long", "right": "put", "ratio": 1, "strike_role": "lower wing", "expiration_role": "same"}, {"asset_class": "option", "side": "short", "right": "put", "ratio": 1, "strike_role": "body", "expiration_role": "same"}, {"asset_class": "option", "side": "short", "right": "call", "ratio": 1, "strike_role": "body", "expiration_role": "same"}, {"asset_class": "option", "side": "long", "right": "call", "ratio": 1, "strike_role": "upper wing", "expiration_role": "same"}]
- **leg_count**: 4
- **market_regimes**: ["range_bound"]
- **directional_bias**: neutral
- **volatility_exposure**: short
- **risk_type**: defined
- **entry_conditions**: ["Research hypothesis: Sell a straddle and buy protective wings.", "Entry thresholds, sizing and evidence remain unvalidated."]
- **exit_conditions**: ["Reassess when thesis fails, liquidity changes or risk limits bind.", "Define tested exit and exercise policy before any implementation."]
- **expiration_requirements**: Same expiry and center strike for short options.
- **contract_selection**: Resolve deliverables, strike ordering, tenor and liquidity; numeric delta/DTE/IV thresholds require future validation.
- **maximum_profit**: Net credit at body strike.
- **maximum_loss**: Wider wing less credit, plus costs.
- **greeks_exposure**: Usually short gamma/vega near body; delta changes with spot.
- **liquidity_requirements**: Require fresh two-sided quotes and adequate size; set tested spread, volume and open-interest limits.
- **assignment_expiration_risks**: American shorts can be assigned early; exercise, dividends, pin risk and funding need explicit handling. Long options may auto-exercise; avoid unintended delivery.
- **portfolio_compatibility**: Must fit portfolio exposure and funding limits.
- **references**: [Supporting reference](https://www.optionseducation.org/strategies/all-strategies/short-iron-butterfly)
- **validation_status**: draft
- **execution_eligible**: False
- **supported_brokers**: []
- **candidate_brokers**: ["alpaca"]

## Long call butterfly

- **strategy_id**: long_butterfly
- **version**: 0.1.0
- **name**: Long call butterfly
- **description**: Use a 1:-2:1 call butterfly to target the body strike.
- **category**: neutral
- **asset_classes**: ["option"]
- **legs**: [{"asset_class": "option", "side": "long", "right": "call", "ratio": 1, "strike_role": "lower", "expiration_role": "same"}, {"asset_class": "option", "side": "short", "right": "call", "ratio": 2, "strike_role": "body", "expiration_role": "same"}, {"asset_class": "option", "side": "long", "right": "call", "ratio": 1, "strike_role": "higher", "expiration_role": "same"}]
- **leg_count**: 3
- **market_regimes**: ["range_bound"]
- **directional_bias**: neutral
- **volatility_exposure**: short
- **risk_type**: defined
- **entry_conditions**: ["Research hypothesis: Use a 1:-2:1 call butterfly to target the body strike.", "Entry thresholds, sizing and evidence remain unvalidated."]
- **exit_conditions**: ["Reassess when thesis fails, liquidity changes or risk limits bind.", "Define tested exit and exercise policy before any implementation."]
- **expiration_requirements**: Same expiry; equally spaced strikes. Three distinct legs, four contracts.
- **contract_selection**: Resolve deliverables, strike ordering, tenor and liquidity; numeric delta/DTE/IV thresholds require future validation.
- **maximum_profit**: Wing width less debit at body.
- **maximum_loss**: Net debit plus costs.
- **greeks_exposure**: Gamma/vega/theta change across strikes; sign descriptions apply near body.
- **liquidity_requirements**: Require fresh two-sided quotes and adequate size; set tested spread, volume and open-interest limits.
- **assignment_expiration_risks**: American shorts can be assigned early; exercise, dividends, pin risk and funding need explicit handling. Long options may auto-exercise; avoid unintended delivery.
- **portfolio_compatibility**: Must fit portfolio exposure and funding limits.
- **references**: [Supporting reference](https://www.optionseducation.org/strategies/all-strategies/long-call-butterfly)
- **validation_status**: draft
- **execution_eligible**: False
- **supported_brokers**: []
- **candidate_brokers**: ["alpaca"]

## Short call butterfly

- **strategy_id**: short_butterfly
- **version**: 0.1.0
- **name**: Short call butterfly
- **description**: Reverse a 1:-2:1 call butterfly to favor a move.
- **category**: neutral
- **asset_classes**: ["option"]
- **legs**: [{"asset_class": "option", "side": "short", "right": "call", "ratio": 1, "strike_role": "lower", "expiration_role": "same"}, {"asset_class": "option", "side": "long", "right": "call", "ratio": 2, "strike_role": "body", "expiration_role": "same"}, {"asset_class": "option", "side": "short", "right": "call", "ratio": 1, "strike_role": "higher", "expiration_role": "same"}]
- **leg_count**: 3
- **market_regimes**: ["range_bound"]
- **directional_bias**: neutral
- **volatility_exposure**: long
- **risk_type**: defined
- **entry_conditions**: ["Research hypothesis: Reverse a 1:-2:1 call butterfly to favor a move.", "Entry thresholds, sizing and evidence remain unvalidated."]
- **exit_conditions**: ["Reassess when thesis fails, liquidity changes or risk limits bind.", "Define tested exit and exercise policy before any implementation."]
- **expiration_requirements**: Same expiry; equally spaced strikes. Three distinct legs, four contracts.
- **contract_selection**: Resolve deliverables, strike ordering, tenor and liquidity; numeric delta/DTE/IV thresholds require future validation.
- **maximum_profit**: Credit outside wings.
- **maximum_loss**: Wing width less credit, plus costs.
- **greeks_exposure**: Gamma/vega/theta change across strikes; sign descriptions apply near body.
- **liquidity_requirements**: Require fresh two-sided quotes and adequate size; set tested spread, volume and open-interest limits.
- **assignment_expiration_risks**: American shorts can be assigned early; exercise, dividends, pin risk and funding need explicit handling. Long options may auto-exercise; avoid unintended delivery.
- **portfolio_compatibility**: Must fit portfolio exposure and funding limits.
- **references**: [Supporting reference](https://www.optionseducation.org/strategies/all-strategies/short-call-butterfly)
- **validation_status**: draft
- **execution_eligible**: False
- **supported_brokers**: []
- **candidate_brokers**: ["alpaca"]

## Long straddle

- **strategy_id**: long_straddle
- **version**: 0.1.0
- **name**: Long straddle
- **description**: Buy a call and put at one strike to seek a large move.
- **category**: volatility
- **asset_classes**: ["option"]
- **legs**: [{"asset_class": "option", "side": "long", "right": "call", "ratio": 1, "strike_role": "body", "expiration_role": "same"}, {"asset_class": "option", "side": "long", "right": "put", "ratio": 1, "strike_role": "body", "expiration_role": "same"}]
- **leg_count**: 2
- **market_regimes**: ["large_move"]
- **directional_bias**: neutral
- **volatility_exposure**: long
- **risk_type**: defined
- **entry_conditions**: ["Research hypothesis: Buy a call and put at one strike to seek a large move.", "Entry thresholds, sizing and evidence remain unvalidated."]
- **exit_conditions**: ["Reassess when thesis fails, liquidity changes or risk limits bind.", "Define tested exit and exercise policy before any implementation."]
- **expiration_requirements**: Same strike and expiry.
- **contract_selection**: Resolve deliverables, strike ordering, tenor and liquidity; numeric delta/DTE/IV thresholds require future validation.
- **maximum_profit**: Unbounded call-side upside; put-side payoff bounded by zero stock price.
- **maximum_loss**: Combined premium plus costs.
- **greeks_exposure**: Positive gamma/vega; negative theta; delta not necessarily zero.
- **liquidity_requirements**: Require fresh two-sided quotes and adequate size; set tested spread, volume and open-interest limits.
- **assignment_expiration_risks**: American shorts can be assigned early; exercise, dividends, pin risk and funding need explicit handling. Long options may auto-exercise; avoid unintended delivery.
- **portfolio_compatibility**: Must fit portfolio exposure and funding limits.
- **references**: [Supporting reference](https://www.optionseducation.org/strategies/all-strategies/long-straddle)
- **validation_status**: draft
- **execution_eligible**: False
- **supported_brokers**: []
- **candidate_brokers**: ["alpaca"]

## Long strangle

- **strategy_id**: long_strangle
- **version**: 0.1.0
- **name**: Long strangle
- **description**: Buy out-of-the-money call and put to seek a sufficiently large move.
- **category**: volatility
- **asset_classes**: ["option"]
- **legs**: [{"asset_class": "option", "side": "long", "right": "put", "ratio": 1, "strike_role": "lower", "expiration_role": "same"}, {"asset_class": "option", "side": "long", "right": "call", "ratio": 1, "strike_role": "higher", "expiration_role": "same"}]
- **leg_count**: 2
- **market_regimes**: ["large_move"]
- **directional_bias**: neutral
- **volatility_exposure**: long
- **risk_type**: defined
- **entry_conditions**: ["Research hypothesis: Buy out-of-the-money call and put to seek a sufficiently large move.", "Entry thresholds, sizing and evidence remain unvalidated."]
- **exit_conditions**: ["Reassess when thesis fails, liquidity changes or risk limits bind.", "Define tested exit and exercise policy before any implementation."]
- **expiration_requirements**: Same expiry; put strike below call strike.
- **contract_selection**: Resolve deliverables, strike ordering, tenor and liquidity; numeric delta/DTE/IV thresholds require future validation.
- **maximum_profit**: Unbounded call-side upside; bounded put-side payoff.
- **maximum_loss**: Combined premium plus costs.
- **greeks_exposure**: Positive gamma/vega; usually negative theta.
- **liquidity_requirements**: Require fresh two-sided quotes and adequate size; set tested spread, volume and open-interest limits.
- **assignment_expiration_risks**: American shorts can be assigned early; exercise, dividends, pin risk and funding need explicit handling. Long options may auto-exercise; avoid unintended delivery.
- **portfolio_compatibility**: Must fit portfolio exposure and funding limits.
- **references**: [Supporting reference](https://www.optionseducation.org/strategies/all-strategies/long-strangle-long-combination)
- **validation_status**: draft
- **execution_eligible**: False
- **supported_brokers**: []
- **candidate_brokers**: ["alpaca"]

## Long call calendar

- **strategy_id**: calendar_spread
- **version**: 0.1.0
- **name**: Long call calendar
- **description**: Sell near-term and buy farther-term call at one strike.
- **category**: volatility
- **asset_classes**: ["option"]
- **legs**: [{"asset_class": "option", "side": "short", "right": "call", "ratio": 1, "strike_role": "same", "expiration_role": "near"}, {"asset_class": "option", "side": "long", "right": "call", "ratio": 1, "strike_role": "same", "expiration_role": "far"}]
- **leg_count**: 2
- **market_regimes**: ["term_structure"]
- **directional_bias**: neutral
- **volatility_exposure**: mixed
- **risk_type**: defined
- **entry_conditions**: ["Research hypothesis: Sell near-term and buy farther-term call at one strike.", "Entry thresholds, sizing and evidence remain unvalidated."]
- **exit_conditions**: ["Reassess when thesis fails, liquidity changes or risk limits bind.", "Define tested exit and exercise policy before any implementation."]
- **expiration_requirements**: Far expiry strictly after near expiry; manage before near exercise.
- **contract_selection**: Resolve deliverables, strike ordering, tenor and liquidity; numeric delta/DTE/IV thresholds require future validation.
- **maximum_profit**: No single terminal bound without a valuation and exit policy.
- **maximum_loss**: Initial debit for intact managed spread; exercise and funding can add costs.
- **greeks_exposure**: Term-vega, gamma and theta depend on both maturities.
- **liquidity_requirements**: Require fresh two-sided quotes and adequate size; set tested spread, volume and open-interest limits.
- **assignment_expiration_risks**: American shorts can be assigned early; exercise, dividends, pin risk and funding need explicit handling. Long options may auto-exercise; avoid unintended delivery.
- **portfolio_compatibility**: Must fit portfolio exposure and funding limits.
- **references**: [Supporting reference](https://www.optionseducation.org/strategies/all-strategies/long-call-calendar-spread-call-horizontal)
- **validation_status**: draft
- **execution_eligible**: False
- **supported_brokers**: []
- **candidate_brokers**: ["alpaca"]

## Long call diagonal

- **strategy_id**: diagonal_spread
- **version**: 0.1.0
- **name**: Long call diagonal
- **description**: Use different call strikes and expirations for directional term exposure.
- **category**: volatility
- **asset_classes**: ["option"]
- **legs**: [{"asset_class": "option", "side": "long", "right": "call", "ratio": 1, "strike_role": "lower", "expiration_role": "far"}, {"asset_class": "option", "side": "short", "right": "call", "ratio": 1, "strike_role": "higher", "expiration_role": "near"}]
- **leg_count**: 2
- **market_regimes**: ["term_structure"]
- **directional_bias**: bullish
- **volatility_exposure**: mixed
- **risk_type**: defined
- **entry_conditions**: ["Research hypothesis: Use different call strikes and expirations for directional term exposure.", "Entry thresholds, sizing and evidence remain unvalidated."]
- **exit_conditions**: ["Reassess when thesis fails, liquidity changes or risk limits bind.", "Define tested exit and exercise policy before any implementation."]
- **expiration_requirements**: Far long expiry after near short expiry; long strike below short strike.
- **contract_selection**: Resolve deliverables, strike ordering, tenor and liquidity; numeric delta/DTE/IV thresholds require future validation.
- **maximum_profit**: Path and exit dependent across expirations.
- **maximum_loss**: Net debit for intact managed spread; exercise and funding can add costs.
- **greeks_exposure**: Delta and term-vega depend on both strikes and maturities.
- **liquidity_requirements**: Require fresh two-sided quotes and adequate size; set tested spread, volume and open-interest limits.
- **assignment_expiration_risks**: American shorts can be assigned early; exercise, dividends, pin risk and funding need explicit handling. Long options may auto-exercise; avoid unintended delivery.
- **portfolio_compatibility**: Must fit portfolio exposure and funding limits.
- **references**: [Supporting reference](https://www.fidelity.com/learning-center/investment-products/options/options-strategy-guide/long-diagonal-spread-calls)
- **validation_status**: draft
- **execution_eligible**: False
- **supported_brokers**: []
- **candidate_brokers**: ["alpaca"]

## Covered call

- **strategy_id**: covered_call
- **version**: 0.1.0
- **name**: Covered call
- **description**: Own deliverable shares and sell a call against them.
- **category**: income_hedging
- **asset_classes**: ["equity", "option"]
- **legs**: [{"asset_class": "equity", "side": "long", "right": null, "ratio": 100, "strike_role": "not applicable", "expiration_role": "no expiry; 100 shares illustrative for standard deliverable"}, {"asset_class": "option", "side": "short", "right": "call", "ratio": 1, "strike_role": "selected", "expiration_role": "same"}]
- **leg_count**: 2
- **market_regimes**: ["uptrend"]
- **directional_bias**: bullish
- **volatility_exposure**: short
- **risk_type**: defined
- **entry_conditions**: ["Research hypothesis: Own deliverable shares and sell a call against them.", "Entry thresholds, sizing and evidence remain unvalidated."]
- **exit_conditions**: ["Reassess when thesis fails, liquidity changes or risk limits bind.", "Define tested exit and exercise policy before any implementation."]
- **expiration_requirements**: One call expiry; shares must cover actual contract deliverables.
- **contract_selection**: Resolve deliverables, strike ordering, tenor and liquidity; numeric delta/DTE/IV thresholds require future validation.
- **maximum_profit**: Strike less stock cost basis plus premium, per share.
- **maximum_loss**: Stock cost basis less premium if stock goes to zero, plus costs.
- **greeks_exposure**: Positive net delta, short option gamma/vega.
- **liquidity_requirements**: Require fresh two-sided quotes and adequate size; set tested spread, volume and open-interest limits.
- **assignment_expiration_risks**: American shorts can be assigned early; exercise, dividends, pin risk and funding need explicit handling. Long options may auto-exercise; avoid unintended delivery.
- **portfolio_compatibility**: Requires fully owned deliverable shares; caps stock upside.
- **references**: [Supporting reference](https://www.optionseducation.org/strategies/all-strategies/covered-call-buy-write)
- **validation_status**: draft
- **execution_eligible**: False
- **supported_brokers**: []
- **candidate_brokers**: ["alpaca"]

## Cash-secured put

- **strategy_id**: cash_secured_put
- **version**: 0.1.0
- **name**: Cash-secured put
- **description**: Sell a put with cash reserved for assignment.
- **category**: income_hedging
- **asset_classes**: ["option"]
- **legs**: [{"asset_class": "option", "side": "short", "right": "put", "ratio": 1, "strike_role": "selected", "expiration_role": "same"}]
- **leg_count**: 1
- **market_regimes**: ["uptrend"]
- **directional_bias**: bullish
- **volatility_exposure**: short
- **risk_type**: defined
- **entry_conditions**: ["Research hypothesis: Sell a put with cash reserved for assignment.", "Entry thresholds, sizing and evidence remain unvalidated."]
- **exit_conditions**: ["Reassess when thesis fails, liquidity changes or risk limits bind.", "Define tested exit and exercise policy before any implementation."]
- **expiration_requirements**: One expiry; reserve full exercise funding for actual deliverables.
- **contract_selection**: Resolve deliverables, strike ordering, tenor and liquidity; numeric delta/DTE/IV thresholds require future validation.
- **maximum_profit**: Net premium.
- **maximum_loss**: Strike less premium per share at zero stock price, plus costs.
- **greeks_exposure**: Positive delta; short gamma/vega; generally positive theta.
- **liquidity_requirements**: Require fresh two-sided quotes and adequate size; set tested spread, volume and open-interest limits.
- **assignment_expiration_risks**: American shorts can be assigned early; exercise, dividends, pin risk and funding need explicit handling. Long options may auto-exercise; avoid unintended delivery.
- **portfolio_compatibility**: Cash must cover exercise obligation; stock ownership after assignment allowed.
- **references**: [Supporting reference](https://www.optionseducation.org/strategies/all-strategies/cash-secured-put)
- **validation_status**: draft
- **execution_eligible**: False
- **supported_brokers**: []
- **candidate_brokers**: ["alpaca"]

## Protective put

- **strategy_id**: protective_put
- **version**: 0.1.0
- **name**: Protective put
- **description**: Add a put to hedge owned shares.
- **category**: income_hedging
- **asset_classes**: ["equity", "option"]
- **legs**: [{"asset_class": "equity", "side": "long", "right": null, "ratio": 100, "strike_role": "not applicable", "expiration_role": "no expiry; 100 shares illustrative for standard deliverable"}, {"asset_class": "option", "side": "long", "right": "put", "ratio": 1, "strike_role": "selected", "expiration_role": "same"}]
- **leg_count**: 2
- **market_regimes**: ["uptrend"]
- **directional_bias**: bullish
- **volatility_exposure**: long
- **risk_type**: defined
- **entry_conditions**: ["Research hypothesis: Add a put to hedge owned shares.", "Entry thresholds, sizing and evidence remain unvalidated."]
- **exit_conditions**: ["Reassess when thesis fails, liquidity changes or risk limits bind.", "Define tested exit and exercise policy before any implementation."]
- **expiration_requirements**: Put coverage expires; match actual deliverables.
- **contract_selection**: Resolve deliverables, strike ordering, tenor and liquidity; numeric delta/DTE/IV thresholds require future validation.
- **maximum_profit**: Unbounded stock upside less put cost.
- **maximum_loss**: Stock basis plus put premium less strike per covered share, plus costs.
- **greeks_exposure**: Reduced positive delta; long option gamma/vega.
- **liquidity_requirements**: Require fresh two-sided quotes and adequate size; set tested spread, volume and open-interest limits.
- **assignment_expiration_risks**: American shorts can be assigned early; exercise, dividends, pin risk and funding need explicit handling. Long options may auto-exercise; avoid unintended delivery.
- **portfolio_compatibility**: Requires shares and hedge premium budget; protection has an expiry.
- **references**: [Supporting reference](https://www.optionseducation.org/strategies/all-strategies/protective-put-married-put)
- **validation_status**: draft
- **execution_eligible**: False
- **supported_brokers**: []
- **candidate_brokers**: ["alpaca"]

## Collar

- **strategy_id**: collar
- **version**: 0.1.0
- **name**: Collar
- **description**: Hold shares, buy downside put and sell an upside call.
- **category**: income_hedging
- **asset_classes**: ["equity", "option"]
- **legs**: [{"asset_class": "equity", "side": "long", "right": null, "ratio": 100, "strike_role": "not applicable", "expiration_role": "no expiry; 100 shares illustrative for standard deliverable"}, {"asset_class": "option", "side": "long", "right": "put", "ratio": 1, "strike_role": "lower", "expiration_role": "same"}, {"asset_class": "option", "side": "short", "right": "call", "ratio": 1, "strike_role": "higher", "expiration_role": "same"}]
- **leg_count**: 3
- **market_regimes**: ["uptrend"]
- **directional_bias**: bullish
- **volatility_exposure**: mixed
- **risk_type**: defined
- **entry_conditions**: ["Research hypothesis: Hold shares, buy downside put and sell an upside call.", "Entry thresholds, sizing and evidence remain unvalidated."]
- **exit_conditions**: ["Reassess when thesis fails, liquidity changes or risk limits bind.", "Define tested exit and exercise policy before any implementation."]
- **expiration_requirements**: Same option expiry; match deliverables; put strike below call strike.
- **contract_selection**: Resolve deliverables, strike ordering, tenor and liquidity; numeric delta/DTE/IV thresholds require future validation.
- **maximum_profit**: Call strike less share basis less net option debit.
- **maximum_loss**: Share basis plus net option debit less put strike, plus costs.
- **greeks_exposure**: Reduced delta; net gamma/vega/theta vary with strikes.
- **liquidity_requirements**: Require fresh two-sided quotes and adequate size; set tested spread, volume and open-interest limits.
- **assignment_expiration_risks**: American shorts can be assigned early; exercise, dividends, pin risk and funding need explicit handling. Long options may auto-exercise; avoid unintended delivery.
- **portfolio_compatibility**: Requires owned shares; exchanges upside for downside protection.
- **references**: [Supporting reference](https://www.optionseducation.org/strategies/all-strategies/collar-protective-collar)
- **validation_status**: draft
- **execution_eligible**: False
- **supported_brokers**: []
- **candidate_brokers**: ["alpaca"]

## Delta hedging policy

- **strategy_id**: delta_hedging
- **version**: 0.1.0
- **name**: Delta hedging policy
- **description**: Adjust shares against measured option delta; this is a policy, not a static payoff.
- **category**: income_hedging
- **asset_classes**: ["equity", "option"]
- **legs**: [{"asset_class": "option", "side": "long", "right": "call", "ratio": 1, "strike_role": "existing option exposure", "expiration_role": "same"}, {"asset_class": "equity", "side": "dynamic", "right": null, "ratio": 100, "strike_role": "not applicable", "expiration_role": "no expiry; 100 shares illustrative for standard deliverable"}]
- **leg_count**: 2
- **market_regimes**: ["variable"]
- **directional_bias**: dynamic
- **volatility_exposure**: mixed
- **risk_type**: path_dependent
- **entry_conditions**: ["Research hypothesis: Adjust shares against measured option delta; this is a policy, not a static payoff.", "Entry thresholds, sizing and evidence remain unvalidated."]
- **exit_conditions**: ["Reassess when thesis fails, liquidity changes or risk limits bind.", "Define tested exit and exercise policy before any implementation."]
- **expiration_requirements**: Match hedge horizon to inventory; define rebalance and exercise rules.
- **contract_selection**: Resolve deliverables, strike ordering, tenor and liquidity; numeric delta/DTE/IV thresholds require future validation.
- **maximum_profit**: No fixed maximum; depends on option inventory and hedge path.
- **maximum_loss**: No universal bound; gaps, costs, stale Greeks and rebalancing can produce losses.
- **greeks_exposure**: Targets portfolio delta; leaves gamma, vega and jump risk.
- **liquidity_requirements**: Require fresh two-sided quotes and adequate size; set tested spread, volume and open-interest limits.
- **assignment_expiration_risks**: American shorts can be assigned early; exercise, dividends, pin risk and funding need explicit handling. Long options may auto-exercise; avoid unintended delivery.
- **portfolio_compatibility**: Must fit portfolio exposure and funding limits.
- **references**: [Supporting reference](https://www.optionseducation.org/advancedconcepts/delta)
- **validation_status**: draft
- **execution_eligible**: False
- **supported_brokers**: []
- **candidate_brokers**: ["alpaca"]

## LEAPS (representative long call)

- **strategy_id**: leaps
- **version**: 0.1.0
- **name**: LEAPS (representative long call)
- **description**: LEAPS is a long-dated option category; this draft specifies a long call only.
- **category**: income_hedging
- **asset_classes**: ["option"]
- **legs**: [{"asset_class": "option", "side": "long", "right": "call", "ratio": 1, "strike_role": "selected", "expiration_role": "long-dated"}]
- **leg_count**: 1
- **market_regimes**: ["uptrend"]
- **directional_bias**: bullish
- **volatility_exposure**: long
- **risk_type**: defined
- **entry_conditions**: ["Research hypothesis: LEAPS is a long-dated option category; this draft specifies a long call only.", "Entry thresholds, sizing and evidence remain unvalidated."]
- **exit_conditions**: ["Reassess when thesis fails, liquidity changes or risk limits bind.", "Define tested exit and exercise policy before any implementation."]
- **expiration_requirements**: Verify actual long-term listed expiry; tenor alone is not a complete strategy.
- **contract_selection**: Resolve deliverables, strike ordering, tenor and liquidity; numeric delta/DTE/IV thresholds require future validation.
- **maximum_profit**: Unbounded for this long-call variant.
- **maximum_loss**: Premium paid plus costs for long-call variant.
- **greeks_exposure**: Positive delta/gamma/vega; material rate and long-horizon volatility sensitivity.
- **liquidity_requirements**: Require fresh two-sided quotes and adequate size; set tested spread, volume and open-interest limits.
- **assignment_expiration_risks**: American shorts can be assigned early; exercise, dividends, pin risk and funding need explicit handling. Long options may auto-exercise; avoid unintended delivery.
- **portfolio_compatibility**: Must fit portfolio exposure and funding limits.
- **references**: [Supporting reference](https://www.optionseducation.org/optionsoverview/leaps-strategies)
- **validation_status**: draft
- **execution_eligible**: False
- **supported_brokers**: []
- **candidate_brokers**: ["alpaca"]
