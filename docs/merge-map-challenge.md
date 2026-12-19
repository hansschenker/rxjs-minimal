# Can mergeMap be the only operator?

[RxJS Minimal](../README.md) · [The teaching guide](from-meaningful-name-to-more-fundamental-composition.md) · [Run the experiments](../examples/verify.mts)

Give the class a stream of scores. The first exercise is to double each score. The second is to keep only passing scores. The third is to take the first score and stop.

**Which exercise needs a capability that the first two never use?**

In RxJS 7.8.2, [`flatMap`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/flatMap.ts) is a deprecated alias for [`mergeMap`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeMap.ts). We use the name `mergeMap` throughout. Its projection turns each input into an inner source. By default, the inner subscriptions may overlap.

## Define the experiment

The phrase “one operator” only has meaning once we say what else the solution can use.

| Allowed in a candidate | What it contributes |
| --- | --- |
| The supplied source | The input values, timing and lifetime |
| Any finite composition of `mergeMap` calls | Projection, a per-subscription index, inner subscriptions and merging |
| `of(value)` and `EMPTY` | A synchronous single value or no values, followed by completion |
| Pure, terminating functions of ordinary values and indices | Arithmetic, testing conditions and choosing an inner source |

For this first trial, use ordinary numbers or strings, default concurrency, and no hidden state, external cancellation, manual subscriptions, custom Observables, timers or Subjects. The reference implementations and the test harness can use the full RxJS API. The source may be live or on demand. Both candidates must face the same input schedule.

A successful reduction preserves the values **and** their times, errors, completion, and the subscription lifetime at the source. Where sharing matters, also compare the number of upstream connections. Extra internal subscriptions are a cost to measure separately.

## 1. Construct the successful cases

For each received value, ask how many values the corresponding inner source should produce. A synchronous singleton supplies one. An empty inner supplies zero.

| Intended behavior | Candidate inside `source$.pipe(…)` | Decision |
| --- | --- | --- |
| `map(double)` | `mergeMap(x => of(double(x)))` | Emit one transformed value |
| `filter(passes)` | `mergeMap(x => passes(x) ? of(x) : EMPTY)` | Emit either one or zero |
| `skip(n)` | `mergeMap((x, i) => i >= n ? of(x) : EMPTY)` | Use the zero-based input index |
| `ignoreElements()` | `mergeMap(() => EMPTY)` | Omit every value and retain the terminal signal |

With scores 42, 65 and 90, a passing score is at least 60. Both `filter(passes)` and `skip(1)` emit 65 and 90. Now change the first score to 80. The filter admits it. The index rule still skips it. A single successful trace can hide a different rule.

The index is already a small piece of state supplied by `mergeMap`. If we also allow its concurrency argument, `mergeMap(project, 1)` gives the queue policy of [`concatMap`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/concatMap.ts). Record that extra permission when comparing reductions.

## 2. Try to take one value

A tempting candidate selects the value at index zero and discards everything else.

```ts
const keepFirstValue = (value: string, index: number): Observable<string> =>
  index === 0 ? of(value) : EMPTY

const candidate$ = source$.pipe(mergeMap(keepFirstValue))
const reference$ = source$.pipe(take(1))
```

Predict the outcome when the source emits A at 2 ms and B at 5 ms, then stays open. The test harness stops observing at 8 ms.

| Virtual time | `take(1)` | `mergeMap(keepFirstValue)` |
| --- | --- | --- |
| 0 ms | Subscribes | Subscribes |
| 2 ms | Delivers A, completes and detaches | Delivers A and stays subscribed |
| 5 ms | Already detached | Receives B and selects an empty inner |
| 8 ms | Already finished | The test harness cancels the subscription |

Now replace B with an error at 5 ms. The reference has already completed. The candidate delivers the error. With a shared source, detaching this observer need not stop the producer for other observers.

**Keeping one value and ending a subscription are two different decisions.**

### Why more nesting cannot repair this case

[The completion check in RxJS](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeInternals.ts) requires the outer source to have completed, the queue to be empty and all active inner subscriptions to have finished. Returning `EMPTY` finishes just one inner subscription.

Consider a source that emits an unknown value once and stays open forever. Any correct solution has to obtain that value from the source. If the source is the outer input, its `mergeMap` cannot complete normally. If it is an active inner, its parent must wait for it. Each enclosing `mergeMap` has the same obligation. A finite chain therefore cannot deliver the early normal completion required by [`take(1)`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/take.ts) under these rules.

A second quick test is an empty source. In a pipeline starting directly with `EMPTY.pipe(mergeMap(project))` the projection runs zero times. Adding more downstream `mergeMap` calls still produces no value. [`defaultIfEmpty(42)`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/defaultIfEmpty.ts) needs to act on completion to supply 42.

## 3. Change one rule at a time

| New permission | What to try | What to inspect |
| --- | --- | --- |
| A concurrency limit | Queue work with `mergeMap(project, 1)` | When does the second projection run? |
| A timer source | Return a delayed inner for each input | What supplies the clock? What happens to a pending value on error? |
| A completion-aware operation | Supply a fallback for an empty source | How does the candidate learn the source has finished? |
| Explicit subscription control | Stop after the first value | Who completes the output and tears down the input? |

An unrestricted `new Observable(...)` can implement the entire target behavior inside its subscription function. Counting just the operator names in the surrounding pipe would hide that work. A useful search for primitives records **which capabilities each rewrite consumes**.

## 4. Measure a rewrite that works

Compare `map(double)` with `mergeMap(x => of(double(x)))` on the same synchronous sequence. The second version creates and subscribes to a singleton Observable for each value. The direct [`map` implementation](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/map.ts) can forward the transformed value immediately.

The [timing exercise](../examples/measure-map.mts) warms up both versions, alternates their order, and checks the output count, sum and synchronous completion. One run on Node.js 24.24.0 with RxJS 7.8.2 gave these results.

| Implementation | Median elapsed time per 200,000 numbers, 16 samples each |
| --- | ---: |
| `map(double)` | 3.744 ms |
| `mergeMap(x => of(double(x)))` | 39.325 ms |

These numbers describe a single synchronous workload. Runtime, hardware and competing work affect timings. The exercise measures neither every operator nor an application with asynchronous I/O.

## What this trial establishes

The same small vocabulary expresses several useful value transformations. It lacks a way to complete normally while a required source stays open. This identifies one capability a more complete vocabulary would have to supply. Finding the smallest sufficient set remains an open project question.

For historical context, Paul Taylor [described `flatMap` as monadic bind](https://github.com/ReactiveX/rxjs/issues/34#issuecomment-249697485). His [performance comment](https://github.com/ReactiveX/rxjs/issues/34#issuecomment-249837925) discusses implementing `flatMap` using `of` and `ap`. The experiment here asks the converse question and states its own assumptions.
