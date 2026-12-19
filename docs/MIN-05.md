# MIN-05 — State and Memory

[Roadmap](ROADMAP.md) · [MIN-04](MIN-04.md) · [10 executable tests](../examples/verify-min-05.mts) · RxJS 7.8.2

**Research direction** — Hans Schenker

**Analysis and verification** — ChatGPT (OpenAI)

## Intuition

A sensor reports whether a test passed. After every reading, display how many tests have passed so far. The second reading is `false` in both runs.

| History | Current reading | Input index | Required total |
| --- | --- | --- | --- |
| `true, false` | `false` | 1 | 1 |
| `false, false` | `false` | 1 | 0 |

One pure projection receiving just `(false, 1)` has the same information in both runs. It cannot choose two different totals. Before adding `scan` to our vocabulary, try changing **what the next projection counts**.

## Experiment 1 — Can cardinality carry memory?

[MIN-03](MIN-03.md) allows a finite `of` to emit more than one value. Give every reading a marker holding its original index `i`. For a pass, emit one extra token, `null`, just before the marker. A second `mergeMap` counts every token it receives, including the ones it discards.

| Reading | Original index `i` | Tokens sent | Index `j` at marker | Total `j − i` |
| --- | --- | --- | --- | --- |
| `true` | 0 | `null, 0` | 1 | 1 |
| `false` | 1 | `1` | 2 | 1 |
| `true` | 2 | `null, 2` | 4 | 2 |
| `true` | 3 | `null, 3` | 6 | 3 |

At marker `i`, exactly `i` earlier markers have arrived. Every other preceding token represents a pass, including the current pass if there was one. Subtracting the two indices gives the running count.

```ts
const countWithIndices = (flags$: Observable<boolean>): Observable<number> =>
  flags$.pipe(
    mergeMap((flag, i) => flag ? of(null, i) : of(i)),
    mergeMap((marker, j) => marker === null ? EMPTY : of(j - marker))
  )
```

This uses [Level A](MIN-02.md) with finite variadic `of`. No user variable is updated. The two indices belong to separate `mergeMap` stages within the subscription. A pass consumes two token positions and a failure consumes one. All inner work is synchronous, so each total reaches the observer in the reading's turn. Assume ordinary, non-reentrant inputs and indices within JavaScript's safe integer range.

The direct solution makes the intended memory explicit.

```ts
flags$.pipe(scan((count, flag) => count + Number(flag), 0))
```

The first experiment explains how a counter can arise from composition. For application code, `scan` expresses the rule directly and avoids the extra tokens.

## Experiment 2 — Can a count bring back an object?

A live source delivers a fresh object A, then a different object B on a later turn. It remains open. [`pairwise()`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/pairwise.ts) must stay silent on A and emit `[A, B]` on B. The first slot must contain the **same reference** the source supplied, even if both objects look identical.

Use one subscription to that source, no other live inputs, pure functions, and no external store. A and B have no links to each other. Consider the [Level A and B](MIN-02.md) building blocks.

- Synchronous work on A can capture A in a nested projection. Once that work finishes, B has no route back to that projection.
- `NEVER` can keep a branch alive and a concurrency limit can hold work in a queue. In this experiment B cannot make a silent branch emit or free a permanently occupied slot.
- An index can encode counts. It cannot reconstruct a fresh opaque reference. Subscribing again inside A's projection would change the required source subscription trace.

This is a structural argument for this one-source experiment. The two-index example shows why a blanket claim that `mergeMap` has no memory would be too strong.

### A Level C construction

Add [`scan`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/scan.ts) to carry a value from one input to the next. The transition remembers the current input and prepares an optional pair. The emission rule forwards that pair when present.

```ts
type History<T> = { current: T, pair?: [T, T] } | null

const pairsWithScan = <T,>(source$: Observable<T>): Observable<[T, T]> =>
  source$.pipe(
    scan<T, History<T>>((last, current) =>
      last === null ? { current } : { current, pair: [last.current, current] }, null),
    mergeMap(step => step?.pair ? of(step.pair) : EMPTY)
  )
```

| Input | Remember for next time | Deliver now |
| --- | --- | --- |
| A | A | Nothing |
| B | B | `[A, B]` |
| C | C | `[B, C]` |

The initial `null` describes the absence of a history object. An input of `null` or `undefined` still goes inside `current`. By the time the observer receives `[A, B]`, the state already holds B. Even if the observer edits the pair and immediately sends C, the next result is `[B, C]`. The candidate retains the last pair in its state until the next update or teardown. Native `pairwise` only needs the previous value and a flag.

## Who owns the memory?

By default each subscription starts with its own accumulator. Use an immutable seed and return a new state when it changes. RxJS does not clone a mutable seed object. To see what sharing changes, let one observer connect at 0 ms and another at 2 ms. The source emits 10 at 1, 20 at 3 and 30 at 5, then completes at 7. Both observers stay through completion.

| Workflow | What is shared? | What the second observer receives |
| --- | --- | --- |
| `share(), scan(add, 0)` | Source only | 20 at 3, 50 at 5 |
| `scan(add, 0), share()` | One running total | 30 at 3, 60 at 5 |
| `scan(add, 0), shareReplay({ bufferSize: 1, refCount: true })` | One running total and its latest value | 10 immediately at 2, 30 at 3, 60 at 5 |

Each row has one source connection. In the first row, the late observer starts counting at zero. In the second, the earlier 10 contributes to the next total. In the third, replay makes that 10 visible immediately. **Remembering a value for the next calculation and replaying it to a new observer are separate decisions.**

## When should the state become visible?

[`scan`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/scan.ts) and [`reduce`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/reduce.ts) both use [`scanInternals`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/scanInternals.ts). With addition and seed zero, they calculate the same running state.

| Input | `scan(add, 0)` | `reduce(add, 0)` |
| --- | --- | --- |
| 10, 20, complete | 10, 30, complete | 30 at completion, then complete |
| Complete immediately | Complete | 0, then complete |
| 10, 20, error | 10, 30, error | Error only |

The seed initializes the calculation. `scan` publishes on each input. `reduce` publishes on successful completion. Cancelling a pending reduction provides no completion signal to trigger that final value.

## Verification and finding

The [tests](../examples/verify-min-05.mts) compare both counters with independently calculated prefix counts for all **511 Boolean sequences of lengths 0 through 8**. Virtual-time checks cover source errors, overlapping subscriptions, cancellation, late observers and replay. The pair tests check identity, empty and singleton inputs, repeated subscriptions, `undefined` and synchronous feedback.

Run `node --test examples/verify-min-05.mts` after the [one-time installation](../README.md#run-the-examples).

**Ask what must survive an input, who can read it, and when it becomes visible.** The experiment gives a restricted count and a sufficient extension for pairs. It leaves the weakest possible memory primitive open. [MIN-06 — Lifetime and Cancellation](MIN-06.md) asks what must happen when the first value should also end the workflow.
