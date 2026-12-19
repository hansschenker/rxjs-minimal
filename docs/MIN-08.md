# MIN-08 — Source Coordination

[Roadmap](ROADMAP.md) · [MIN-07](MIN-07.md) · [14 executable tests](../examples/verify-min-08.mts) · RxJS 7.8.2

**Research direction** — Hans Schenker

**Analysis and verification** — ChatGPT (OpenAI)

## Intuition

Orders `a` and `b` arrive before the first exchange rate `x`. When `x` arrives, which order should we price?

- Match the first order with the first rate. Price **a**.
- Keep a preview of the most recent order up to date. Price **b**.
- Issue a quote only when an order arrives and a rate is available. Price **neither**. Wait for the next order.

All three workflows consume the same two input types and produce the same type of pair. **Which values do we keep, and which arrival may put them together?**

## Specification

Orders arrive at 1, 3 and 7 ms, then complete at 8. Rates arrive at 4, 6 and 10 ms, then complete at 12. Both cold inputs start at 0 on the test clock. The operators introduce no delay or sharing. Read `ax` as the pair `[a, x]`.

| Time | Input | `zip` | `combineLatest` | `orders$.pipe(withLatestFrom(rates$))` |
| --- | --- | --- | --- | --- |
| 1, 3 | Orders a, b | — | — | — |
| 4 | Rate x | ax | bx | — |
| 6 | Rate y | by | by | — |
| 7 | Order c | — | cy | cy |
| 8 | Orders complete | Wait for a rate for c | Keep c | Complete and release rates |
| 10 | Rate z | cz, complete and release rates | cz | Disconnected |
| 12 | Rates complete | Disconnected | Complete | Disconnected |

- [`zip`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/zip.ts) queues unmatched values. Each pair consumes the oldest item from each queue. A completed input with an empty queue ends the result. At 8, c is still waiting.
- [`combineLatest`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/combineLatest.ts) keeps one slot per input. Once both slots are filled, every arrival triggers a pair. A completed input keeps its last value available. The result completes when both inputs have completed.
- [`withLatestFrom`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/withLatestFrom.ts) keeps the latest rate. Only an order can trigger a pair. Orders arriving before the first rate are discarded. The orders determine normal completion.

An error from either active input fails the workflow. Observer cancellation ends it silently. Both release the remaining connections. If the producer is shared, other observers may keep it running.

## Decomposition

### Can we connect to both inputs with Level A?

Putting `rates$` **inside the projection for each order** gives every order its own rate subscription. Try two orders at 1 and 5 ms with a cold rate sequence that emits x and y one and three milliseconds after connection. The result is ax, ay, bx, by. The rate sequence starts twice.

Instead, make the two source descriptions themselves the outer values. [Level A](MIN-02.md) already lets us do this for two inputs of the same type.

```ts
of(left$, right$).pipe(mergeMap(branch$ => branch$))
```

This connects to the left input first and then the right, allowing overlap. The outer `of` can finish while both inputs are still active. Try two sensors that use the same alphabet. Readings a, b, c arrive at 1, 3 and 5 ms in both runs. Both sensors complete at 6.

| Left sensor | Right sensor | Merged readings | Required `combineLatest` pairs |
| --- | --- | --- | --- |
| a, b | c | a, b, c | bc at 5 |
| a, c | b | a, b, c | ab at 3, cb at 5 |

Even perfect memory of the merged readings cannot distinguish these histories. **Label each reading before merging** if a later decision needs to know its origin.

Even if we label every arrival, consider two runs with different orders at 3 and the same rate x at 4. The rate and its position in the merged sequence agree. The required pairs differ. To include the actual order object in the pair, we need a way for the rate to reach the earlier order, just as in [the previous-object experiment](MIN-05.md).

### Add source identity and memory

Wrap each arrival in a one-property object identifying its origin. Add just [`scan`](MIN-05.md) at Level C to remember the latest value on each side. This construction accepts different input types.

```ts
type Latest<A, B> = { left: A } | { right: B } | { left: A, right: B }

const latestWithScan = <A, B>(left$: Observable<A>, right$: Observable<B>): Observable<[A, B]> => {
  const a$ = left$.pipe(mergeMap(left => of({ left })))
  const b$ = right$.pipe(mergeMap(right => of({ right })))
  return of(a$, b$).pipe(
    mergeMap(branch$ => branch$),
    scan<Latest<A, B>>((state, update) => ({ ...state, ...update })),
    mergeMap(state => 'left' in state && 'right' in state
      ? of<[A, B]>([state.left, state.right])
      : EMPTY)
  )
}
```

The first update initializes the state. At 3 ms, `{ left: b }` replaces `{ left: a }`. At 4, spreading `{ right: x }` over that state fills the missing slot. The projection releases `[b, x]`. Testing for the presence of a property lets even `undefined` count as a reading.

Each subscription owns its slots. Each delivery creates a fresh pair. Editing the pair cannot replace a stored reference. The objects inside it still belong to the original inputs.

Could we get `withLatestFrom` by allowing only left updates to emit? Look again at 8 ms. The merged workflow would still be connected to rates, waiting for both inputs to finish. We also need **the authority to end the result when orders complete**.

## Verification

With synchronous `of('a', 'b')` and `of('x', 'y')`, connection order matters even though all deliveries share an instant.

| Workflow | First connection | Pairs |
| --- | --- | --- |
| `zip` | Orders | ax, by |
| `combineLatest` and the construction | Orders | bx, by |
| `withLatestFrom` | Rates | ay, by |

The [tests](../examples/verify-min-08.mts) also check overlapping live subscriptions, cancellation, errors on either input, repeated equal values and an update during delivery. In RxJS 7.8.2, if one input completes empty and the other stays open, both versions of the latest-pair workflow stay silent and connected to the open input until cancellation.

### Two counterexamples within a single turn

| Experiment | Native `combineLatest` | Tagged inputs and `scan` |
| --- | --- | --- |
| First input fails synchronously. The second logs its subscription and teardown. | Report error, enter second factory, release second | Report error only |
| Both inputs are connected. A completes, then B completes. B logs its teardown. | Deliver completion, release B | Release B, deliver completion |

In the first experiment the native subscription loop still reaches the second factory with a closed subscriber. The candidate's outer `of` stops before emitting the second description. In the second experiment the native implementation completes as soon as its active count reaches zero. [`mergeInternals`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeInternals.ts) checks for the last inner during finalization, after its upstream teardown in this trace.

## Finding

The construction reproduces the tested pairs and virtual times. The two counterexamples rule out full equivalence. **A coordination policy decides what to retain, which arrival can emit, and when to release each source.** [MIN-09 — Errors and Completion](MIN-09.md) explores what we can do with the terminal notifications themselves.

Run `node --test examples/verify-min-08.mts` after the [one-time installation](../README.md#run-the-examples).
