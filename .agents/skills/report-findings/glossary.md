# Glossary

Each term is followed by what it is in plain words, then **good**, a general rule of thumb for what a good value looks
like. The fund's own measured values live in the untracked `.agents/skills/report-findings/measurements.md` and are
quoted ahead of these. Add terms here as they appear, and record a value a study measures in that file, never here.

## Statistics and evaluation

- **Information coefficient (IC)** — the rank correlation, within one session, between what a model forecast for each
  name and what each name then did; averaged over sessions. **Good:** 0 is noise; what pays depends on the cost a
  trade must clear; above 0.10 is rare anywhere.
- **Spearman vs Pearson correlation** — correlation of ranks versus correlation of raw values. **Good:** the IC is
  Spearman, so one extreme name cannot dominate it.
- **AUC (area under the ROC curve)** — the chance a model scores a random positive case above a random negative one.
  **Good:** 0.5 is a coin; 0.7+ is useful.
- **Basis point (bp)** — one hundredth of a percent; 10bp on $10,000 is $10. **Good:** depends on the cost it must
  clear; a round trip in liquid names costs on the order of 10bp.
- **Standard error (SE)** — how far an estimate would wobble if the experiment were rerun on fresh data.
  **Good:** an effect is worth reading when it is at least 2 SE from zero (or from its baseline).
- **Session-clustered standard error** — a standard error that treats each trading day as one observation, because
  trades on the same day move together. **Good:** this is the honest one; 10,000 trades over 5 sessions is closer to 5
  observations than to 10,000.
- **t-statistic (t)** — an estimate divided by its standard error. **Good:** |t| ≥ 2 clears the usual bar when
  observations are many; with few sessions it needs to be larger (see p-value).
- **p-value** — the chance of a result at least this extreme if there were no effect. **Good:** with many independent
  observations |t| ≥ 2 is roughly p below 0.05, but with five sessions the same t is p near 0.12, so read p from the t
  distribution with sessions minus one degrees of freedom; either way it says nothing about whether the effect is
  large enough to pay.
- **Multiple testing** — trying many candidates until one passes, so some pass by luck alone (20 tries at p 0.05
  expect one). **Good:** raise the bar with the count of candidates tried.
- **Simpson's paradox** — a signal that reads one sign pooled and the other sign within every group, because the
  groups make up different shares of each side compared, so the pooled read is a mix of groups rather than an effect.
  **Good:** quote a pooled read only after no declared group differs from it beyond its block error.
- **Berkson's paradox** — choosing winners on a blend of two measures makes those measures look related among the
  winners even when they are unrelated overall, because a winner weak on one must be strong on the other.
  **Good:** choose on the one declared measure, and read no relation between two measures among winners chosen on
  both.
- **Statistical power** — the chance a test detects an effect that is really there; an injected-signal check
  measures it. **Good:** confirm the test can see a planted effect before trusting it to report none.
- **Synthetic recovery** — an arm is run on a generated market with an effect planted at a stated strength and on
  the same market with nothing planted; it is admitted only if the difference lands on the stated strength signed
  by the arm's direction (a falling arm planted at 20 bp should read -20 bp), at a bar raised by every attempt.
  **Good:** the signed expected reading inside the recovered interval.
- **Effective sample size** — how many independent observations the data is really worth after correlation.
  **Good:** report it beside the row count; the row count flatters.
- **Autocorrelation** — a series resembling its own recent past, so neighbouring observations are not independent.
  **Good:** near zero in returns; positive autocorrelation shrinks the effective sample size.
- **Null / permutation null / shuffled-label null** — the same pipeline run on data where the effect has been
  deliberately destroyed (labels shuffled), so whatever it reports is the machinery's own bias. **Good:** near the
  metric's no-signal value (0 for IC, 0.5 for AUC), and the real reading must beat it by a margin in the metric's
  better direction.
- **Oracle** — an arm that is handed the true answer, giving the ceiling no model can beat. **Good:** shows how much
  room there is; a model near the oracle is suspicious.
- **Trivial baseline / trivial arm** — the simplest thing that could be done instead (do nothing, predict the
  average). **Good:** the model must beat it, and skill is quoted against it.
- **Hash coin** — a deterministic pseudo-random choice derived from a hash (of a name, a session), so a split is random
  but reproducible. **Good:** not a quality measure; it guarantees no one chose the split.
- **Ridge regression** — a linear model with a penalty that shrinks coefficients toward zero to avoid overfitting.
  **Good:** a strong cheap baseline; a fancier model must beat it.
- **Gradient-boosted trees (booster)** — many small decision trees added one at a time, each correcting the last.
  **Good:** beats ridge when the relationship is non-linear; not by default.
- **Rounds / early stopping** — how many trees a booster adds; early stopping halts once validation stops improving.
  **Good:** stopping at very few rounds means there was little to learn.
- **Magnitude calibration (slope)** — whether a forecast's size in bp matches what follows: regress the realised
  return on the forecast; a slope of 1 means "forecast 5bp, get 5bp on average". **Good:** near 1; a slope well under 1
  means the forecast is too large. Fixed by multiplying the forecast by a slope fitted on other data.
- **Calibration** — whether stated probabilities come true at their stated rates (70% forecasts happen 70% of the
  time). **Good:** observed matches forecast within noise in every band.
- **Quantile / decile / bands (0.1, 0.9)** — cut points of a distribution; 0.1 is the value 10% of outcomes fall
  below. A 0.1–0.9 band should contain 80% of outcomes. **Good:** ~10% land below the 0.1 forecast and ~10% above
  the 0.9 one.
- **Median** — the middle value; half above, half below. **Good:** resistant to outliers, unlike the mean.
- **Rank cut** — selecting names by rank (top 10%) rather than by a fixed threshold. **Good:** ranks stay stable as
  levels drift.
- **Folds / walk-forward** — splitting time into blocks and always training on the past and testing on the next
  block. **Good:** the only honest test for a time series; results should hold across folds.
- **Construction / validation / confirm / kept-out sessions** — the data used to build, to tune, to check once, and
  never to touch until the end. **Good:** a result counts only on sessions the model never saw.
- **Split-sample (halves) test** — compare the effect in the first and second half and test whether they differ.
  **Good:** no significant difference; "both halves positive" is not the test.
- **Regression to the mean** — the best-scoring arm on one sample tends to score lower on the next with nothing
  changed, because part of its lead was luck. **Good:** expect it; judge a winner on data that did not pick it.
- **Mutual information (as share of entropy)** — how much knowing one variable reduces uncertainty about another,
  as a fraction of the total uncertainty. **Good:** compare against the permutation null; a few percent is typical.
- **Undefined share** — the fraction of inputs where an estimate could not be computed. **Good:** small and always
  reported; 40% undefined means the estimate describes a different population.
- **Variance across seeds** — how much a result changes when only the random seed changes. **Good:** some variation;
  suspiciously low variance means the data's shape pins the metric.
- **Sharpe ratio** — average return divided by its volatility, annualised. **Good:** above 1 is good, above 2 is
  excellent and rare after costs.
- **Sortino ratio** — Sharpe that penalises only downside volatility. **Good:** read like Sharpe, usually higher.
- **Fundamental law of active management** — the information ratio (excess return over its volatility) is roughly IC
  times the square root of breadth, the number of independent bets. **Good:** a small IC can still pay over many
  independent bets; correlated bets count as fewer.
- **Grid / off-grid evaluation** — scoring a model on the fixed set of decision times it was designed for (grid)
  versus times between them (off-grid). **Good:** off-grid close to grid; a large drop means it learned the grid.

## Market microstructure

- **Spread / half-spread** — the gap between the best price to sell (bid) and to buy (ask); crossing it once costs
  half of it. **Good:** under 2bp is tight, and few names quote that tight.
- **Touch** — the best bid and best ask, the top of the order book. Trading "at the touch" means at those prices.
- **Tick** — the smallest price increment (one cent for most stocks), or one market event (a trade or quote update).
- **Microprice** — the mid-price nudged toward the side with less size queued, a better guess of the next price.
- **Order-flow imbalance** — net buying pressure from changes at the touch: size added on the bid minus the ask.
  **Good:** positive tends to precede up-moves over seconds to minutes.
- **Quote imbalance** — bid size against ask size at the touch, from −1 (all ask) to +1 (all bid).
- **Buy-initiated / sell-initiated** — whether a trade happened because a buyer crossed to the ask (aggressive buy)
  or a seller hit the bid.
- **Sweep / sweep imbalance / signed sweep volume** — an aggressive order that walks through several price levels at
  once; the imbalance is buy sweeps minus sell sweeps, and signed volume weights each by size.
- **Queue** — the line of resting orders at one price; an order fills only after those ahead of it.
- **Resting vs crossing** — resting waits in the book to be filled (earns the spread, may not fill); crossing takes
  the other side immediately (pays the spread, always fills).
- **Fill rate** — the share of resting orders that actually fill. **Good:** depends on the strategy; read with
  adverse selection.
- **Adverse selection** — the orders that do fill are disproportionately the ones you wish had not, because someone
  better informed traded against you.
- **Conservative / optimistic fill bound** — the pessimistic and generous assumptions about whether a simulated
  resting order would have filled. **Good:** a result must survive the conservative bound.
- **Cross-name flow** — order flow in other, related names used to forecast this one.
- **Roll measure** — a spread estimated from how prices bounce between trades. **Good:** a rough check only, never a
  substitute for quoted spreads.
- **Bounce (bid-ask bounce)** — apparent reversal caused by trades alternating between bid and ask, not by any real
  price change. **Good:** a reversal that vanishes when one bar is skipped was bounce.
- **NBBO / SIP** — the national best bid and offer, as published by the official consolidated feed (the SIP).
- **MBO / MBP-1 / MBP-10** — order-book feeds at three depths: every individual order (market-by-order), the best
  level only (market-by-price, top of book), or the best ten levels. **Good:** use the shallowest feed that answers
  the question; each deeper feed costs far more storage.
- **Opening and closing auction** — single-price crosses at the open and close where much of the day's volume trades.

## Options and volatility

- **Implied volatility (IV)** — the volatility an option's market price implies; the market's forecast of movement
  over the option's life. **Good:** on average 1–2 points above what is then realised; a gap recent realised vol does
  not explain is information.
- **Realised volatility** — the volatility a price series actually showed, annualised (1% a day ≈ 16% a year).
  **Good:** the thing implied vol is judged against.
- **Range (OHLC) estimator** — a volatility estimate built from open, high, low and close rather than closes alone
  (Parkinson, Garman-Klass, Rogers-Satchell, Yang-Zhang). **Good:** far less noisy on short windows, but biased low
  in thinly traded names because sparse trading shrinks the observed range.
- **Skew (volatility skew)** — how implied vol differs across strikes; equity puts usually carry higher vol than
  calls. **Good:** measure as an absolute vol-point difference between fixed strikes (or fixed deltas), scaled by
  √time-to-expiry; never divide by the ATM vol level.
- **Dealer gamma** — how option market makers' hedges respond to price moves: long gamma means they sell rises and
  buy dips (damping), short gamma means they chase moves (amplifying).
- **Pinning** — a stock held near a heavy option strike into expiry by hedging flow; needs the hedge to be large
  against the name's volume, so it shows in illiquid names.
- **Vol crush** — the drop in implied vol once a scheduled event has passed and the uncertainty is resolved.
- **Implied jump** — the one-day move the option market prices for a scheduled event, backed out by subtracting
  the normal days' variance from the total variance of the first expiry after the event.
- **Borrow cost / short rebate** — the fee to borrow shares for a short; the rebate is the interest earned on the
  short-sale proceeds less that fee, and the short also pays any dividend. **Good:** under ~40bp a year for easy
  names; a hard borrow shows up as a gap between call and put prices (put-call parity).
- **Put-call parity** — the no-arbitrage tie between a call, a put, the stock, its dividends and cash at one strike
  and expiry; a persistent gap prices something real, usually borrow cost or an early-exercise premium.

## Portfolio and returns

- **Gross / net** — return before and after trading costs. **Good:** only net pays.
- **Cost breakeven** — the forecast skill (or gross return) at which a strategy exactly covers its costs.
  **Good:** the bar every result must clear, not zero.
- **Net bp per trade / per session** — average profit after costs per trade, or per trading day. **Good:** positive
  under the conservative fill bound and at least 2 SE from zero.
- **Long-short (top/bottom decile) portfolio** — buy the names ranked highest, short those ranked lowest, equal
  dollars each side; that makes it dollar-neutral, which is not beta-neutral when the two sides move with the market
  by different amounts.
- **Market-net target** — a name's return minus the market's, so the model predicts the stock and not the index.
- **Volatility-scaled target** — a return divided by the name's typical volatility, so quiet and wild stocks count
  alike.
- **Beta-neutral** — sized so the portfolio's exposure to the market's moves is zero.
- **Cost-gated** — a trade is taken only when its forecast exceeds its expected cost.
- **SEC fee / TAF** — small regulatory charges on sales (SEC fee) and on trades (FINRA's trading activity fee); tiny
  per trade but nonzero, unlike the zero commission.
- **Dollar volume** — shares traded times price; the honest measure of liquidity, unlike share volume.
- **Universe** — the set of names a study is run over; it is part of the answer and journaled beside it.
- **Volatility drag (geometric against arithmetic mean)** — compounding daily returns grows money at the geometric
  mean, which sits below the plain average by about half the daily variance, so two strategies with the same average
  compound differently. **Good:** small beside the mean at low volatility; at 8bp a day and 50bp daily volatility the
  drag is about 0.1bp.

## Thermodynamic structure

- **Energy** — one number scoring a candidate book given the market: minus its expected edge, plus its risk, plus the
  cost of trading to it; the allocator seeks the lowest. **Good:** below the current book's, so the trades improve
  the risk-adjusted score after their cost; a book can score lower while giving up expected net dollars to shed risk.
- **Solver** — the method that searches for the book the energy scores lowest, kept apart from the energy: the energy
  scores any book and the solver chooses one, then cuts it to the net and gross limits. Clipping places each name at
  its own lowest and ignores the couplings, so it misses the joint minimum wherever a priced coupling binds; the
  quadratic solver sweeps one book until no name moves, or keeps the last sweep's book at its cap, journaled as
  capped; no solver lists every candidate book.
- **Assembled and learned energy** — one energy, its fields set by forecasting models graded two ways: assembled, as
  `energy.rs` builds it today, takes forecasts graded each on its own return error; learned, planned and not built,
  would grade them by the net of the book the solver builds from them. Either way the models forecast, the energy
  scores and the solver chooses.
- **Field** — the pull on one name's holding on its own, from its forecast (or a holding fixed in place), before any
  other name is considered; the cost of reaching it is the transition penalty's, not the field's.
- **Coupling (spring)** — how holding one name changes the value of holding another: the risk price times their
  covariance, so two names that move together cost extra risk held side by side.
- **Couplings fallback** — a decision whose energy was meant to price risk between names through the fitted covariance
  but could not, so it was solved with the playbook's declared couplings instead; the journal records the cause (a
  name the covariance cannot price, the index's Sharpe unread or stale, no risk price derived (journaled under its
  former tag `temperature`) or no net band derived).
  **Good:** zero fallbacks in a session; one is a finding, not noise.
- **Precision (inverse couplings)** — the inverse of the covariance, read as hedge ratios once every other name is
  accounted for; not part of the energy, it maps the fields to the lowest book when no limit or transition binds. In
  the textbook models whose variables are returns the couplings are the precision; ours are holdings, which makes
  them the covariance.
- **Transition penalty (friction)** — the priced cost of trading from the current book to the candidate, which holds
  the book in place until a move clears it.
- **Risk price** — the dollars of expected edge given up per dollar squared of the book's variance, derived so that,
  in the quadratic energy, a book earning the daily return target at the fund's margin over the better of the index's
  Sharpe and cash's scores below any larger or smaller multiple of itself; the Sharpe gate reads the same benchmark.
- **Temperature** — how widely a sampler spreads around the lowest energy: at zero it returns only the minimum, above
  zero it draws books in proportion to exp(-energy / temperature). Not the risk price.
- **Quadratic energy** — an energy built only from each holding times a number and pairs of holdings multiplied
  together; with a positive risk price it is a bowl with one bottom, which the quadratic solver reaches to integer
  rounding unless capped. The transition penalty's V shape is not quadratic but keeps the bowl convex, so the solver
  takes it too, and a squared impact cost stays quadratic. Impact growing faster than linearly but not as a square
  stays convex yet leaves the solver's closed-form step; a cardinality cap, whole lots or impact concave in shares
  break the convexity and can make several bottoms.
- **Ground state** — the lowest-energy book within each name's room, before the net and gross limits cut it to the
  target; the trades are the target's difference from the current book. The solver's book reaches it only when the
  quadratic solver converges or no priced coupling binds.
- **Energy basin** — a valley of the energy that every start inside it settles into; a convex energy, as ours is
  today, has one, and several basins are what make a solve depend on where it starts.
- **Eigenmodes** — the independent directions the energy's bowl curves along, each with its own steepness; for the
  risk term these are the covariance's principal components, the market usually the steepest.
- **Curvature** — how steeply the energy rises moving a holding away from the bottom, set by its variance times the
  risk price; the quadratic solver moves a name to its pull divided by its own curvature.
- **Relaxation (energy descent)** — the solve at each decision: the fields and couplings have changed, and the
  quadratic solver's sweeps move each coupled name against the others until the book stops moving, journaled as
  skipped (a clipping solver, or no priced coupling binding a name), converged or capped (the sweep limit reached
  first). **Good:** no solve capped; a capped solve stopped before the bottom.
- **Coordinate sweep** — the quadratic solver's step: each name in turn moved to its own lowest energy with every
  other name held, repeated until a full sweep changes nothing or the sweeps reach their cap; Gibbs sampling at zero
  temperature.
- **Gibbs sampling** — drawing one variable at a time from its distribution given all the others, repeated until the
  draws stop depending on the start; the result is samples from the whole Boltzmann distribution.
- **Block Gibbs and graph colouring** — names that share no coupling are drawn together, after colouring the coupling
  graph so no two coupled names share a colour; a dense covariance needs a colour per name. Real-valued factor units
  cannot cut that to two while keeping the same distribution over holdings: integrating them out lowers the coupling
  between names, and the risk term raises it.
- **Mixing and burn-in** — how quickly a sampler forgets its starting book, and the early draws discarded before it
  has. **Good:** successive draws close to uncorrelated well within the decision's latency budget.
- **Annealing (cooling)** — sampling first at a high temperature, where draws can climb out of one basin into another,
  then lowering the temperature step by step so they settle in the deepest; it ends near zero, at one book rather than
  a spread. It helps only an energy with several basins, as a cap on how many names are held makes (up to one basin
  per set of names that fits), and adds nothing to a convex one.
- **Seeded draw** — a pseudo-random draw from a recorded starting number, so the same seed, generator and inputs
  repeat the same draws; recording it lets a sampler's replay reproduce its live run.
- **Boltzmann distribution (cloud)** — the probability of each book in proportion to exp(-energy / temperature); seen
  as samples, a cloud around the basin's bottom.
- **Posterior spread** — how far the chosen book would move as the fields and couplings vary over their own
  measured errors, propagated through the solve, the solution's own error; unmeasured, never zero, until that is done.
  Sampling books from one fixed energy does not produce it, since that spread comes from the temperature even when
  the inputs are exact. It is not the chance the book makes money. **Good:** narrow beside the trades it licenses; a
  wide spread argues for trading smaller.
- **Ising model, Boltzmann machine** — the textbook energy of per-unit fields plus pairwise couplings, the shape the
  allocator's energy takes and the one thermodynamic hardware samples natively.
- **Clamped and hidden units** — clamped units are observed and fixed during a solve (quotes, fills, the book); hidden
  units are inferred (a regime, a factor loading).
- **Phase, regime** — a distinct state of the market: the session phase is clamped, a regime would be a hidden unit.
- **Regime model** — a model of hidden market states: the states, the odds of switching between them, and how the
  market typically looks in each (in the textbook, a hidden Markov model's transitions and emissions). Fitted to data
  in which no state is labelled.
- **Generating from a model (imagined data)** — running a probability model forward to draw examples it finds likely;
  for a regime model, draw a state, draw conditions typical of it, draw the next state from the switching odds, and
  repeat. What it generates shows what the model believes; an energy whose negative phase is sampled sets such draws
  against the data, while a regime model's probabilities sum to one by construction and its fit needs none.
- **Negative phase** — the training term from the model's own probabilities summing to one: it raises the energy of
  what the model favours but the data does not, balancing the positive phase that lowers the energy of what happened.
  Every likelihood fit of an energy needs it, hidden units or not; a small model computes it exactly, a large one
  samples it.
- **Contrastive training** — fitting an energy by lowering it on real examples and raising it on generated negatives,
  the family the negative phase belongs to.
- **Probabilistic bit (p-bit)** — a hardware bit that flips at random with a bias set by its input, so a network of
  them performs Gibbs sampling physically instead of spending compute on random numbers; the basis of thermodynamic
  computing chips.

## Process

- **Declaration** — the study's free choices (windows, thresholds, splits) fixed in writing before any result is
  seen.
- **Returns bar** — the minimum net return a direction must show to be worth pursuing, set in advance.
- **Admission criteria** — four questions a new direction must pass before it is opened: a returns bar, a reachable
  size, an underserved gap, and a capability we hold.
- **Arm** — one variant in a comparison (the model, the null, the trivial baseline), named with its parameters.
- **Kill** — a direction declared refuted, scoped to exactly the conditions under which it failed.
- **False-split rate** — how often a rule that cuts a sample into bins finds a cut when the bins are really the same;
  the share of pure-noise samples it splits. **Good:** at or under the declared level, 5% here; a rule that splits
  noise half the time is reading luck as structure.
- **Haircut (Bonferroni)** — a stricter bar for a test that tried several candidates: the required separation grows
  with the number of candidates so that the chance any one of them passes by luck stays at or under the declared level.
  The level is a ceiling, and in the spread-bin fit it covers one bin's candidate cuts, not the whole recursive fit.
  **Good:** a false-pass rate at or under the ceiling; whether the bar costs power is judged separately, by how often
  it finds a planted difference of known size.
- **Explained share** — the fraction of each name's daily return variance the covariance model's factors (market and
  industry) account for, averaged over the fitted names that file an industry; the rest is the name's own residual.
  **Good:** a third of variance explained is typical for US equities, and near zero means the factors carry nothing. A
  slightly negative value can come from clean data, because each loading is pulled toward the cross-section's and can
  then fit worse than no factors at all; check both the fit and the data. A name's share far below zero (under -1,
  which the model refuses and leaves out of the average) points to broken data, such as an unadjusted split or a stale
  close.
- **Rotation null** — the same returns with each name's series shifted in time by its own offset, so every name keeps
  its own returns but its days no longer line up with the market, which stays in place, or with other names' (names
  given the same offset stay aligned with each other); the model's explained share on these shifted panels is what
  broken alignment scores. **Good:** the real panel's share beats every rotation, which is the pass; the margin over
  the rotations' mean and their standard deviation are reported beside it as its size, not as the criterion.
