# PAPER v3: one portfolio chooses BTC or ETH

The prior v2 section remains unchanged. Its two asset-specific adaptive
portfolios do not rank one asset against another and skip high volatility.
They also require their historical evidence to outperform the market baseline.
On the 31 Dec 14:59 report, adaptive v2 saw 24 BTC / 23 ETH eligible windows,
made 0 entries, and declined respectively 16 / 8 because the market forecast
was no worse or the regime changed; 7 / 4 high-volatility refusals were
reported. That is not evidence that the bot is disconnected.

## Preregistered PAPER rule
- Start: 31 Dec 2026 15:20 Chelyabinsk (10:20 UTC); end 10 Jan 2027
  12:00 Chelyabinsk. If operationally deployed after the start, describe
  the test accurately as a forward journal replay using frozen local rules,
  not a live historical decision. No results before start count.
- Two independent virtual $300 ledgers: shared static model control and
  shared adaptive v3. Both compare BTC and ETH and may hold exactly one
  position across both. Stake 1% of available virtual balance rounded down
  to cents, daily 6% maximum loss from opening/day peak (includes proposed
  full loss). Official outcome receipts only, never Binance direction.
- Existing sparse first recorded frame 75–80s (market_log bucket 15) and
  dense first recorded frames in 85th and 87th seconds (market_log_fresh5).
  The public decision time is 86s; rank candidates available at that instant.
  Later execution data (and outcome) cannot select the asset, direction, or
  expert. Assess only one preselected asset at its 87-second observed frame;
  if unavailable or invalid, skip rather than retroactively switch.
- Calm/trend/mixed/reversal/high regimes; reversal means strong previous
  trend opposed by first closed minute. Select experts separately per
  asset/regime by Brier accuracy from outcomes available before decision
  (strict full-second receipt); history <=120 samples from 3 days before start
  onward. The market may win; no guarantee of entry or return. Fixed
  standard 40 samples, high 60 plus required Brier improvement and recent
  segment confirmation; this is threshold exploration, not profit-fit.
- Full cost-inclusive $3 initial virtual stake against recorded levels only,
  +2¢ slippage, current known fee, no duplicate/crossed/expired books,
  at least nine shares on top level and raw ask >=20¢ with all-in cost <=70¢.
  No liquidity fabrication. Standard 6 percentage-point probability advantage,
  max 3¢ spread, ask growth <=2¢ and bid decline <=1¢ across observations.
  High volatility requires 10 percentage points, spread <=1.5¢,
  ask growth <=1¢, no bid decline, at least double displayed fill quantity
  at top level. These strict high-vol rules are intentionally conservative.
- Rank excess above the regime-specific minimum margin using the smaller of
  first- and common-frame advantage. Stable tie order BTC then ETH. No later
  prices, realized P/L, or unobserved hypothetical execution choose the asset.
- Report reasons per asset and model choice per regime, selected asset/mode
  counts, ROI, wins/closed, max drawdown, cash, and open position.

## Verification / release scope
The new module is strictly read-only via SQLite query_only, no gateway,
wallet, credentials, entry engine, history mutation or real orders. Only
app/reportall.py adds a new section; existing v2 source is byte unchanged.
Uses already recorded dense BTC/ETH observations (BTC/ETH fresh continuation
active through 10 Jan), requires no migration, no changed sampler or feed.
The isolated report subprocess and PAPER2 MCP report automatically include
the new section; no new Telegram command required.

Candidate branch: paper2-cross-asset-adaptive-3112 on existing PAPER2
base 2ebf72b. Verify exact PAPER2 target (@Gallyamai_bot, node de8) remains
PAPER and its own existing DB/volume intact. Do not deploy to
@Polymarkertest_bot or alter historical/test parameters. No real money.
After rollout obtain one fresh complete PAPER2 /reportall, verify new
section v3 and old sections unchanged, report whether any eligible quotes
exist; do not treat synthetic unit fixtures or local integration as
market performance. Evaluate forward results to the preregistered end,
not simply adding trades when ROI is negative.

Run `python -m pytest -q`. Targeted test file covers causal selection,
no future execution fallback, global one-position, delayed outcomes,
prior evidence and regime separation, high-mode constraints, actual
read-only DB and report entry point, asset switch/tie, market abstention.
