# MIN-17 — Expressive Power versus Execution Efficiency

[Roadmap](ROADMAP.md) · [MIN-16](MIN-16.md) · [Record workflow](../examples/min-17.mts) · [13 executable tests](../examples/verify-min-17.mts) · [Benchmark](../examples/measure-min-17.mts) · RxJS 7.8.2

**Research direction** — Hans Schenker

**Analysis and verification** — ChatGPT (OpenAI)

## Intuition

A reader has 100,000 scores ready. Exactly one is 65. Every other score is 42. The display wants the first passing score.

Move 65 from the first position to the last. The display still receives **65 and completion**, synchronously, during one subscription. How much more work happens before the display can close?

To answer, count how many scores the reader visits and how many inner subscriptions each workflow starts. Then measure the elapsed time. A virtual clock alone will show the same instant for both runs.

## Specification — Three ways to find the first pass

Use the [MIN-16 contract](MIN-16.md). A score of 60 or more passes. Deliver the first pass immediately and finish. If the reader completes without a pass, report `EmptyError`. Forward a failure while connected. Cancellation detaches silently. Each subscription starts a new search. Only the explicit sharing experiment shares the input.

| Workflow | What expresses the rule? | Where is the first match remembered? |
| --- | --- | --- |
| [Native `first(passes)`](../examples/min-16.mts) | Filter, take one, require a result | The count inside `take(1)` and the flag inside `throwIfEmpty()` |
| [One receiver](../examples/min-16.mts) | One linked subscriber with local rules | A flag set before delivery |
| [Notification records](../examples/min-17.mts) | Two `mergeMap` stages between `materialize` and `dematerialize` | The index of the second projection |

The third workflow revisits [Paul Taylor's examples](MIN-13.md). Keep `mergeMap`, `of`, `EMPTY`, `pipe` and pure functions. Add two [Level C](MIN-02.md) capabilities. [`materialize`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/materialize.ts) makes a source terminal event available to a projection. [`dematerialize`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/dematerialize.ts) lets a record request actual completion or failure. We also allow construction of an `EmptyError` as the payload of an error record. The classroom predicate only inspects the score.

### Follow 42 and 65 through the two projections

```ts
scores$.pipe(
  materialize(),
  mergeMap(keepMatches(scores$, passes)),
  mergeMap(decideFirst<number>),
  dematerialize()
)
```

`N` carries a value, `C` denotes normal completion and `E` carries an error. Both projections use the default concurrency and synchronous inners. Neither adds a scheduler.

| Source event | First projection | Second projection | Display |
| --- | --- | --- | --- |
| 42 | Return `EMPTY` | Receives nothing | Wait |
| 65 | Forward `N(65)` | Index 0, send `N(65)` followed by `C` | Show 65 and complete |
| A later 90 | Already detached | — | — |

Now replace 65 with 55 and let the reader complete. Both scores were rejected. The first record reaching the second stage is `C` at index zero. That pair means **the reader finished and no match reached us**. Return `E(new EmptyError())`. An actual error record passes through unchanged, even at index zero.

### Can we remove the second projection?

A shorter version sends `N(value)` and `C` together for every pass, ignores failing scores and turns source completion into an absence error. Normally the first pass closes the subscription before the reader can send anything else.

The [tests](../examples/verify-min-17.mts) enumerate every array of length 0 through 6 over 59, 60 and 90. An independent array search predicts the exact prefix read and the result. Each description runs twice. All four versions, **including the shortcut**, agree on the prefix, result and release for all 1,093 arrays. Now change how the third event arrives.

| First two scores | Third event | First projection index | What the second projection knows | Required response to the third event |
| --- | --- | --- | --- | --- |
| 42, 55 | Reader completes | 2 | No match yet, index 0 | Report `EmptyError` |
| 42, 65 | Display completes the reader while receiving 65 | 2 | One match already in delivery, index 1 | Complete normally |
| 42, 55 | Reader sends 90 | 2 | No match yet, index 0 | Show 90 and complete |
| 42, 65 | Display sends 90 back while receiving 65 | 2 | One match already in delivery, index 1 | Suppress 90 and let the original delivery finish |

In each pair the single projection sees the **same event at the same index**. It has no record of which earlier scores passed. The shortcut gives one display 65 followed by `EmptyError` and another display both 65 and 90. The second projection counts just the records admitted by the first. Its index advances before delivery, so it can distinguish the two histories.

This is how [an index can serve as memory](MIN-05.md) during [nested completion](MIN-06.md). The tests also cover nested failure, a throwing predicate, cancellation during delivery, values shaped like notifications, a late observer and virtual subscription spans. Feedback and deliberate throws are diagnostic probes beyond the ordinary benchmark. The shortcut fails the contract and stays out of the timing comparison.

## Verification — Count the work before timing it

For the benchmark, use an on-demand array source with no feedback or sharing. RxJS [checks for a closed subscriber between array elements](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/innerFrom.ts#L77-L82). All three searches can stop at the first pass.

- **First pass at position k**, counting from 1. The first projection starts k inners, including one for each rejection. The second starts one inner that sends two records. Total **k + 1**.
- **No pass in n scores**. The first projection starts n empty inners and one more for source completion. The second starts one to report absence. Total **n + 2**.

The [counting test](../examples/verify-min-17.mts) wraps the same projections in `defer` to count actual inner starts outside the benchmark. Reusing `EMPTY` saves building another description. Each [rejection in `mergeMap`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeInternals.ts#L43-L71) still subscribes to it.

| Position of 65 | Scores read | Per-event inners in native / receiver | Inners in record workflow | Display |
| --- | ---: | ---: | ---: | --- |
| 1 | 1 | 0 / 0 | 2 | 65, completion |
| 1,000 | 1,000 | 0 / 0 | 1,001 | 65, completion |
| 100,000 | 100,000 | 0 / 0 | 100,001 | 65, completion |
| No pass | 100,000 | 0 / 0 | 100,002 | `EmptyError` |

Zero in this table means zero inner subscriptions created for individual events. All three still connect to the source once and allocate subscription state. The counts accumulate over a run. The rejected scores each finish their empty inner before the next score arrives.

### Measure elapsed time separately

Use Node.js 24 after the [one-time installation](../README.md#run-the-examples).

```bash
node --test examples/verify-min-16.mts examples/verify-min-17.mts
node examples/measure-min-17.mts
```

The [benchmark](../examples/measure-min-17.mts) builds the input, workflows and observers before timing. It measures subscription through synchronous return, including delivery and teardown. Each batch is checked afterwards for exactly 65 and completion or a single `EmptyError`. Six warm-up rounds precede 15 timed rounds. The starting workflow rotates, so each runs first five times. The short cases use larger batches to reduce timer noise.

One run on Linux x64 with Node.js 24.24.0, V8 13.6.233.17-node.66 and RxJS 7.8.2 gave the following **median microseconds per subscription**. Each sample is the elapsed time of one batch divided by its subscription count.

| Position of 65 | Subscriptions per batch | Native first | One receiver | Records |
| --- | ---: | ---: | ---: | ---: |
| 1 | 4,096 | 0.567 | 0.260 | 1.303 |
| 1,000 | 64 | 16.534 | 12.883 | 164.494 |
| 100,000 | 1 | 1,618.444 | 1,369.083 | 16,791.311 |
| No pass | 1 | 1,709.008 | 1,364.427 | 17,539.623 |

For the last-position match all three examined 100,000 scores. The record workflow took about 16.8 ms and native `first` about 1.6 ms in this run. The single receiver was fastest here at about 1.4 ms. Each measurement includes all the work in that workflow. We cannot attribute the whole difference to subscribing, infer a fixed ratio or predict how long a live reader will take to produce a score. A missing match also incurs error construction and delivery.

## What did the seventeen chapters establish?

| Original question | Finding |
| --- | --- |
| **H1** — Can familiar names be decomposed? | Yes for many concrete cases. [`first` and `last`](MIN-16.md) compose existing operations. [`concatMap`](MIN-04.md) chooses a concurrency limit. A proposed rewrite still needs a behavioral check. |
| **H2** — Is there a small generating set? | [MIN-11](MIN-11.md) gives seven operations for one shared measurement. Under its rules every removal loses a required behavior. A different vocabulary can change the answer. Finding a smallest set for all of RxJS remains an open question. |
| **H3** — Can `mergeMap` be the sole transformation operator? | [Levels A and B](MIN-02.md) fail on `take(1)` when a required source stays open. The record workflow here succeeds on the tested cases by **adding** terminal observation and control. It leaves the broader historical claim unsettled. |

For the classroom display, write `first(passes)`. To teach it, expand the name. To implement it, decide where the state and the cancellation link belong. To optimize it, try to break the rewrite before you time it.

**The first chapter asked what the name hides. The last asks what the execution has to do to keep that promise.**

[Final conclusion — Can flatMap implement every RxJS operator?](CONCLUSION.md)

[Return to the opening prediction](../README.md#start-with-a-prediction) · [Research roadmap](ROADMAP.md)
