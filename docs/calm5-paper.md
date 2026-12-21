# /calm5: low-volatility forward test (PAPER only)

21 Dec 2026 14:00 through 28 Dec 2026 14:00 Asia/Yekaterinburg,
by market opening time, inclusive start/exclusive end. Settle existing positions
as outcomes become known. Both portfolios start at $300, size at 3% rounded
down to cents and never hold more than one position. Existing reversal signal,
book depth, fee, slippage, delay, price cap and price/volatility protection are
identical. Only the candidate rejects all but the existing pre-trade
`vol5` calm regime (short/long volatility ratio ≤0.8). No history-based
threshold tuning and no trades before the cutoff.

The report opens the journal read-only. Closed P/L, turnover ROI, realized
drawdown and result excluding the largest positive trade are per portfolio.
This is simulation, not live fills. Leave other PAPER paths and real trading
unchanged. Compare on shared source windows, not just common fills.
