# thesis

> This is how we build the fund

- The decision equation: at every moment and for every instrument, the system decides whether to act, and how,
  from what it expects to earn net of what acting costs and what risk it adds
- Everything else is an output: how long we hold, how many names we carry and how often we trade are not settings,
  they fall out of the decision
- Rigor in the laboratory buys risk in the book
- Any idea may be tried; only the reading is checked
- Organic means outputs, not settings
- The machinery is public and the state is private
- Minimal overhead; just code and money
- An event arrives, the forecast updates, cost and risk are priced, a decision is made, a fill comes back
- The fill tightens the cost model that gates the next decision
- The system corrects itself from its own fills, and it widens as it earns the right to
- Rebuild it from its records and it lands in the same state; feed it noise and it reports nothing
- Risk-adjusted return over the index on the same sessions, net of every cost
- The target is two over the better of the index's Sharpe and cash's on the same sessions, read on the return the
  index does not explain, on the sessions we traded and nowhere else
- An edge inside the measurement's error does not count, however large the sample
- Net per session is the goal, and every trade must beat cash
- We think, we talk, we tinker
- A hypothesis becomes a comparison against its baseline in a day, and the comparison carries its own null
- The question is declared before the answer is read
- Every read of a declared question counts against its family, and the catalog is the count
- Work runs in parallel, on a laptop or a box, and the box runs what the laptop ran
- An agent sits in every session, in the same headspace as us
- Not a process-heavy shop
- The target equation gates a result on its residual's margin over the better of the index's Sharpe and zero and its
  mean daily net return, `SHARPE_MARGIN_OVER_INDEX` and `DAILY_RETURN_TARGET_BASIS_POINTS` in
  `src/common/laboratory/sharpe.rs`
- The measurement equations take a reading's error as the largest among its well-supported block groupings and
  raise the bar it is read against with every test in its family: `QUOTED_BLOCKS` in
  `src/common/laboratory/blocks.rs` and `FAMILY_WISE_ERROR_RATE` in `src/common/laboratory/haircut.rs`
- Cost is priced per share with its error, and the error is the floor: an edge net of cost that does not clear it
  is not admitted, by `PricedCost::admit` in `src/common/cost/model.rs`
- The live decide takes the cost model as an argument and adds exposure only under the `AdmittedDelta` that the
  whole delta's admission builds, or on the paper account under its attestation, held by `tests/test_priced_decide.rs`
- The viability equation's trading half is read in one place, `src/common/viability.rs`: the floor the cost model's
  error sets, the threshold admissions cleared as an output, the admitted trades and the net per session against the
  iso-line, journaled at each close or halt as `viability_read`
- The viability equation's economics half, the fee stream and the assets it breaks even at, is read from the private
  economics file's terms on the ledger's equity in `src/common/economics.rs`; the live record, the Sharpe margin over
  the index on the sessions kept with its block-error interval, is journaled as `live_record_read` when the books are
  kept, by `recorded` in `src/common/performance.rs`; and the `report` binary prints both halves with their current
  values
- The fill loop closes as each trading run stops: every journaled fill of a reducing order a run submitted, from each
  session since the last an earlier refit ran in, or when none has since the first a run followed the upload in, is
  costed against its order's decision quote, keyed by the spread its entry's admission priced the exit at, and folded
  into a new cost model version with its error journaled beside it, which the next run's floor reads when its playbook
  follows the lineage the operator approved, each version verified back to its root by `follow` in
  `src/common/cost/lineage.rs`, a root the operator uploaded or one a trader recorded, trusted only beside the
  journaled run that recorded it by `CostRooted::journaled`; a fill the account reports in those sessions of an order
  no run acknowledged, the backstop's close among them, is journaled uncosted with its cause, by `costed` in
  `src/common/cost/refit.rs` and `unfollowed` in `src/common/order.rs`
- An instrument is admitted when it measures what was planted, not merely detects it: the stated strength must lie
  within the recovered interval, in the arm's direction, at a first attempt's bar, by `Recovery::admits_at` in
  `src/common/laboratory/recovery.rs`; the bar raised by every attempt is journaled and warned on, never gated on
- The measurement equations decide whether a reading is real, the target equation whether the strategy ships, and
  the decision equation is what the shipped strategy executes on each event
- The rules for writing code live in `AGENTS.md`, and the rules for running a study in the `guide-study` skill at
  `.agents/skills/guide-study/SKILL.md`
