# From Meaningful Name to More Fundamental Composition

[RxJS Minimal](../README.md) · RxJS 7.8.2 · [Try the mergeMap challenge](merge-map-challenge.md)

A teacher asks for the first passing score. A student writes `filter(passes)` followed by `take(1)`. Another student writes `first(passes)`. Both get 65 from 42, 65, 90.

**What input would reveal whether the students made the same decision?**

## Teach the operator in both directions

Start with a name and uncover the smaller decisions it contains. Then change one decision, rebuild the workflow and see whether another name fits.

| Step | Question for the learner | Example |
| --- | --- | --- |
| Intuition | What do I want to receive? | The first passing score |
| Specification | What qualifies, how many, and when do I stop? | A score of at least 60, once, immediately |
| Decomposition | Which operations express those decisions? | Filter, take one, handle absence |
| Verification | Which input distinguishes the possibilities? | A class in which nobody passed |
| Reconstruction | What name communicates the chosen policy? | `first(passes)` or `first(passes, 0)` |

Use the tables as reading exercises. Cover the middle column and predict it. Then cover the first column and name the behavior.

**How to read the evidence.** Each linked name opens the tagged RxJS source. A composition connects several operations. A specialization fixes an argument or chooses a policy. The tables show the relevant paths with types and overload handling simplified. A teaching rewrite describes the behavior under stated assumptions. Its implementation may use different machinery.

A primitive is a building block we choose to leave unexplained at a particular level. A pure predicate such as `score => score >= 60` is a separate idea. We can reason about that function without a clock or subscription. An operator that uses it still has a lifetime.

## 1. Selection and absence

Suppose both students subscribe at 0 ms. The source produces 42 at 1 ms and 55 at 3 ms, then completes at 5 ms. Both scores fail.

| Workflow | At 5 ms |
| --- | --- |
| `filter(passes), take(1)` | Completes without a value |
| `first(passes)` | Reports `EmptyError` |
| `first(passes, 0)` | Delivers 0 and completes |

The missing decision was **what to do when no match exists**. The fallback applies on normal completion. An upstream error still propagates. If we cancel at 4 ms, none of those 5 ms outcomes reaches us.

For an Observable of numeric scores, these two descriptions express the same decisions.

```ts
const passes = (score: number): boolean => score >= 60

const expanded$ = scores$.pipe(
  filter(passes),
  take(1),
  throwIfEmpty()
)

const named$ = scores$.pipe(first(passes))
```

In this section `p` is a value-only predicate, `d` is a fallback and `i` is a zero-based index. A comma denotes the next operation in a pipe. RxJS also lets a `first` or `last` predicate inspect the source, which a plain `filter` predicate does not receive.

| Meaningful name | More fundamental composition | Decision revealed |
| --- | --- | --- |
| [`skip(n)`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/skip.ts) | `filter((_, i) => i >= n)` | Admit values by position |
| [`first()`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/first.ts) | `take(1), throwIfEmpty()` | Require a value |
| [`first(p)`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/first.ts) | `filter(p), take(1), throwIfEmpty()` | Require a match and finish early |
| [`first(p, d)`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/first.ts) | `filter(p), take(1), defaultIfEmpty(d)` | Supply a fallback when no match arrives |
| [`last()`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/last.ts) | `takeLast(1), throwIfEmpty()` | Wait for completion before deciding |
| [`last(p)`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/last.ts) | `filter(p), takeLast(1), throwIfEmpty()` | Keep the last match |
| [`elementAt(n)`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/elementAt.ts) | `filter((_, i) => i === n), take(1), throwIfEmpty(() => new ArgumentOutOfRangeError())` | Require a position, for integer `n >= 0` |
| [`distinctUntilKeyChanged(k)`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/distinctUntilKeyChanged.ts) | `distinctUntilChanged((a, b) => a[k] === b[k])` | Compare one property against the last emitted object |

Try the reverse direction. Replace `take(1)` with `takeLast(1)` in the worked example. You have changed both which score wins and how long the source has to stay connected.

## 2. Higher-order computation

Each request can start an inner workflow. Suppose A arrives at 1 ms, B at 3 ms and A finishes at 4 ms. With a queue, B waits until 4 ms. Allowing overlap lets B start at 3 ms.

Here `identity` returns the inner Observable it receives. These are parameter specializations in RxJS 7.8.2.

| Meaningful name | More general operation | Decision revealed |
| --- | --- | --- |
| [`concatMap(f)`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/concatMap.ts) | `mergeMap(f, 1)` | Queue inputs and run one inner at a time |
| [`mergeAll()`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeAll.ts) | `mergeMap(identity)` | Allow overlap among supplied inners |
| [`concatAll()`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/concatAll.ts) | `mergeAll(1)` | Subscribe to supplied inners in order |
| [`switchAll()`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/switchAll.ts) | `switchMap(identity)` | Close the previous inner subscription when a new inner arrives |
| [`exhaustAll()`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/exhaustAll.ts) | `exhaustMap(identity)` | Ignore incoming inners while busy |

**A tempting reverse rewrite can change behavior.** With [`exhaustMap(f)`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/exhaustMap.ts), RxJS calls `f` only for admitted values. With `map(f), exhaustAll()`, it calls `f` even for rejected values. Let `f` record its input index. The difference appears as soon as an input arrives while busy.

## 3. Time and control sources

The general operator defines the rule. A Control Observable determines when the rule can act. The scheduler supplies the timing. Here `t` is a nonnegative duration in milliseconds and `s` is the scheduler, normally `asyncScheduler`.

| Meaningful name | More fundamental composition | Decision revealed |
| --- | --- | --- |
| [`auditTime(t, s)`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/auditTime.ts) | `audit(() => timer(t, s))` | Start a window on input, then deliver its latest value |
| [`throttleTime(t, s)`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/throttleTime.ts) | `throttle(() => timer(t, s))` | By default admit the first value and suppress arrivals during the window |
| [`sampleTime(t, s)`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/sampleTime.ts) | `sample(interval(t, s))` | At each periodic tick, deliver the latest fresh value if one exists |
| [`delay(t, s)`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/delay.ts) | `delayWhen(() => timer(t, s))` | Start a delay for each value |
| [`interval(t, s)`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/interval.ts) | `timer(t, t, s)` | Use the same wait before the first tick and between ticks |

These are simplified expressions. For example, `throttleTime` and `delay` can reuse a timer description across separate subscriptions. [`debounceTime`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/debounceTime.ts) illustrates the same fixed-duration idea but implements its own scheduling logic.

### Predict the final value

The input emits A at 3 ms, B at 5 ms and C at 9 ms. It completes at 10 ms. Both observers connect at 0 ms.

| Operator | Output in virtual time | Why |
| --- | --- | --- |
| `sampleTime(4)` | A at 4, B at 8, complete at 10 | There is no tick between C and completion |
| `auditTime(4)` | B at 7, C and completion at 13 | A starts the first window, C starts the next, and the last window finishes |

The same duration produces two timelines. Ask **who starts the clock, and what happens to a pending value when the source completes?**

## 4. Aggregation

A reduction remembers an accumulator and reports the result on normal completion. The choice of initial value predicts what an empty source can produce.

| Meaningful name | Specialization of `reduce` | Empty source |
| --- | --- | --- |
| [`count()`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/count.ts) | `reduce(total => total + 1, 0)` | 0 |
| [`count(p)`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/count.ts) | `reduce((total, x) => p(x) ? total + 1 : total, 0)` | 0 |
| [`min()`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/min.ts) | `reduce((a, b) => a < b ? a : b)` | Completes without a value |
| [`max()`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/max.ts) | `reduce((a, b) => a > b ? a : b)` | Completes without a value |
| [`toArray()`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/toArray.ts) | Append each value to a fresh array per subscription | `[]` |

If an accumulator mutates its array, creating the seed once outside the subscription can leak values into later runs. The placement of that initialization is part of the behavior.

## 5. Creation and sequence composition

Assume ordinary values, Observable inputs where indicated and no scheduler overload. Several of these are teaching rewrites. For example, `startWith` internally uses an array as its first input to `concat`.

| Meaningful name | More fundamental composition | Decision revealed |
| --- | --- | --- |
| [`of(a, b, c)`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/of.ts) | `from([a, b, c])` | Treat each argument as one value |
| [`startWith(a)`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/startWith.ts) | `concat(of(a), source$)` | Emit the prefix before subscribing upstream |
| [`endWith(a)`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/endWith.ts) | `concat(source$, of(a))` | Append only after normal completion |
| [`concat(a$, b$)`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/concat.ts) | `from([a$, b$]).pipe(concatAll())` | Wait for A to complete before subscribing to B |
| [`partition(source$, p)`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/partition.ts) | `[source$.pipe(filter(p)), source$.pipe(filter(x => !p(x)))]` | Construct two complementary views |

A single `partition` expression creates two subscription paths. If both views subscribe to an on-demand source, it can run twice. A shared upstream connection requires an explicit sharing decision. For a synchronous source, the first subscription may already have finished before the second starts.

## 6. Combining inner sources

Both names below use [the same internal composition](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/joinAllInternals.ts) when no result projection is supplied.

| Meaningful name | More fundamental composition | Combination rule |
| --- | --- | --- |
| [`combineLatestAll()`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/combineLatestAll.ts) | `toArray(), mergeMap(sources => combineLatest(sources))` | Once every inner has emitted, update on any inner emission |
| [`zipAll()`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/zipAll.ts) | `toArray(), mergeMap(sources => zip(sources))` | Pair values by position |

Look at `toArray()` first. If the outer source emits two inner Observables at 0 and 3 ms and completes at 6 ms, both operators wait until 6 ms to start subscribing to those inners. A live inner without replay can lose earlier events. If the outer never completes, collection continues without starting the inner subscriptions.

## 7. Distribution and memory

What should happen when the last observer leaves? The short form [`shareReplay(1)`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/shareReplay.ts) answers the question through this configuration for ordinary RxJS 7.8.2 usage.

```ts
share({
  connector: () => new ReplaySubject(1),
  resetOnError: true,
  resetOnComplete: false,
  resetOnRefCountZero: false
})
```

A single connection distributes values. A late observer can receive the latest value. An error permits a fresh connection. Successful completion stays cached.

Consider an on-demand source that emits A, B and C at 1, 3 and 5 ms after each activation and completes after 7 ms. One observer connects at 0 ms and leaves at 4 ms. Another arrives at 8 ms.

| Policy | What the second observer receives |
| --- | --- |
| `shareReplay(1)` | Cached C and completion at 8 ms. The original connection survived the gap. |
| `shareReplay({ bufferSize: 1, refCount: true })` | A at 9, B at 11, C at 13, completion at 15. A new connection started at 8. |

The second policy disconnects an active source when its observer count reaches zero. If that source has already completed successfully, its cached result remains available.

## 8. Scheduling activation and delivery

[`subscribeOn`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/subscribeOn.ts) schedules connection to the upstream source. [`observeOn`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/observeOn.ts) schedules the downstream delivery of each value, error and completion. Those are separate responsibilities.

For an existing RxJS Observable, [`scheduled(source$, s)`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/scheduled/scheduleObservable.ts) combines the two in this order.

```ts
source$.pipe(subscribeOn(s), observeOn(s))
```

[Other input types](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/scheduled/scheduled.ts) can follow different paths. For example, a scheduled array is iterated on the scheduler.

**Cancellation experiment.** An on-demand source emits A after 1 ms and completes after 2 ms. Cancel at 3 ms. With `subscribeOn(s, 5)`, the source never starts. With `observeOn(s, 5)`, the source already finished and the scheduled deliveries are cancelled. Both observers see silence. Only the subscription records reveal which work took place.

## From a vocabulary to a smaller set of operations

The examples expose four recurring techniques.

| Technique | What to look for | Example |
| --- | --- | --- |
| Composition | Several decisions arranged in order | `first(p)` |
| Specialization | A fixed parameter | `concatMap(f)` |
| Control specialization | A predefined Control Observable | `sampleTime(t)` |
| Policy configuration | A group of lifecycle decisions | `shareReplay(1)` |

For the next operator, write down its intention, expand the expression, identify any fixed arguments and policies, and design an input that could disprove the rewrite. Compare notification times, completion, errors, cancellation and source subscriptions. Then rebuild the shortest expression that still communicates the intention.

[Continue with the mergeMap challenge](merge-map-challenge.md) · [Inspect the executable checks](../examples/verify.mts) · [Return to the README](../README.md)
