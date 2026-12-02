# Prediction Contracts: Rules and Pricing

## Contract Anatomy

- An event (for example a central-bank decision) lists several binary contracts (for example "cut 25 bps", "hold", "hike 25 bps"). Each contract has a ticker, a YES side and a NO side.
- YES pays 1.00 USD if the contract's stated condition is true at settlement; NO pays 1.00 USD if it is false. YES price + NO price is close to 1.00 USD, minus spread.

## Reading Settlement Rules

- Read the primary rules text in full: the exact condition, the source of truth, the measurement time and any edge cases.
- Map the thesis to a contract only when the rule matches the condition you believe will happen. "Resolves YES on a 25 bps hike" does not express a cut thesis.
- When the rules are ambiguous or missing, make a no-trade decision and say what is unclear.

## Implied Probability and Edge

- The YES ask is the market's implied probability for buying YES. The NO ask implies the probability for buying NO.
- Edge = your evidence-based probability minus the ask you pay. Require edge that clearly exceeds fees and spread; a probability estimate needs dated evidence, not intuition.
- Expected value per contract = p x 1.00 - price (for a buy), before fees.

## Sizing

1. Execution price = the valid ask for buys, the valid bid for sells.
2. `contracts = floor(cap / price)`; never round up.
3. Verify `contracts * price <= cap` with a calculation tool and check any price ceiling.
4. Report contracts, price, total cost and maximum loss.
