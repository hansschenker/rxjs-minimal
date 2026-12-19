# MIN-16 — Compositional Minimalism versus Implementation Minimalism

[Roadmap](ROADMAP.md) · [MIN-15](MIN-15.md) · [Workflows](../examples/min-16.mts) · [16 executable tests](../examples/verify-min-16.mts) · RxJS 7.8.2

**Research direction** — Hans Schenker

**Analysis and verification** — ChatGPT (OpenAI)

## Intuition

Return to the classroom in [MIN-01](MIN-01.md). The reader sends 42, 65 and 90. One display wants the **first** passing score. A second wants the **last**. Both use the same rule, a score of at least 60.

How much can the two displays share?

| Time in ms | Reader | First display | Last display |
| --- | --- | --- | --- |
| 0 | Connect | Start looking | Start looking |
| 1 | 42 | Ignore | Ignore |
| 3 | 65 | Show 65, complete and detach | Remember 65 |
| 5 | 90 | Already detached | Replace 65 with 90 |
| 7 | Complete | Already detached | Show 90, complete and detach |

With `share()` **before** the searches, one reader stays connected from 0 to 7. Without sharing, each subscription to the on-demand reader starts its own run. The first search ends at 3 and the last at 7. The source supplies the timing in both cases.

Now let the reader fail at 5 instead of sending 90. The first display has finished. The last display reports the failure, even though it has a passing score in hand. **A match settles the first question. Only normal completion can confirm the last match.**

## Specification — What are we trying to minimize?

| Question | What we count | What we allow |
| --- | --- | --- |
| **Compositional minimalism** — Which operations can express both searches? | Distinct operations in a chosen vocabulary | Existing operators, composition and a predicate |
| **Implementation minimalism** — Which machinery can we reuse to build both searches? | Distinct ways to connect, deliver and release resources | A custom Observable, a subscriber linked to its destination, explicit subscription and local state |

The first question treats each available operation as a building block. The second opens those operations and looks for common work. We can answer both for this example without claiming a smallest possible library.

### Express the two policies

Supply a predicate and omit the default value. For the classroom rule, the two expansions differ in one place.

```ts
const passes = (score: number): boolean => score >= 60

scores$.pipe(filter(passes), take(1),     throwIfEmpty())
scores$.pipe(filter(passes), takeLast(1), throwIfEmpty())
```

Across both descriptions we used four distinct operators. Each description has three stages. The compact names `first(passes)` and `last(passes)` each fit in one call. **How many stages does each name actually build?**

In RxJS 7.8.2, [`first`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/first.ts) and [`last`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/last.ts) construct those three stages for this overload. The first test follows the three [lifted descriptions](MIN-14.md) back to the original source before the reader opens. It finds the same depth with either spelling.

Two details matter when generalizing the example.

- A search predicate can inspect the original source. The [executable expansions](../examples/min-16.mts) use `filter((value, index) => matches(value, index, source$))` to preserve all three arguments.
- Normal completion with no match produces an `EmptyError`. Supplying a second argument, even `undefined`, selects a different absence policy. The experiments here omit that argument. A silent reader gives neither search evidence of absence.

### Build the two receivers

[MIN-14](MIN-14.md) followed the connection from the display back to the reader. [MIN-15](MIN-15.md) established why the connection must be ready before the first synchronous read. Put that work in one helper, [`withReceiver`](../examples/min-16.mts).

1. Each subscription creates fresh rules for its display.
2. A subscriber runs those rules on incoming values and normal completion. It forwards source errors and turns a thrown predicate into an error for the display.
3. Link the subscriber to the display **before** subscribing to the source. Closing the display can now stop a cooperative reader immediately.

The same helper runs both policies. Each search builds one upstream subscriber. The two sets of rules supply the differences.

| Event | First receiver | Last receiver |
| --- | --- | --- |
| A score arrives | Test it with the next source index | Test it with the next source index |
| A score qualifies | Claim the first match before delivering it, then request completion | Replace the stored match and wait |
| Source completes with a match | Complete if still active | Deliver the stored value and complete |
| Source completes without a match | Report `EmptyError` | Report `EmptyError` |
| Display cancels | Detach silently | Detach silently and discard the candidate |

The last receiver stores `{ value }` so a matching `undefined` stays distinguishable from an empty search. The first receiver needs only a flag in addition to its source index. The flag matters for a tiny interval that ordinary marbles can hide.

## Verification — Can we skip the next predicate call?

A live source sends 65. While showing 65, the display immediately sends 90 back into the source. The call delivering 65 has yet to return. Does the predicate run on 90?

<details>
<summary>Predict the order, then reveal it</summary>

Yes. In the native composition, [`filter`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/filter.ts) runs before [`take(1)`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/take.ts). The first match has already claimed the single place. The second score still reaches the predicate while delivery is in progress.

</details>

Try combining those stages in one receiver. Both lines below prevent a second score from reaching the display.

```ts
// Preserve the order of the composition.
if (!matches(value, index++, source$) || found) return

// Tempting shortcut.
if (found || !matches(value, index++, source$)) return
```

After the guard, set `found = true` before calling `destination.next(value)`. Then request completion. Now use a diagnostic predicate that throws on 90.

| Rule | What happens during the nested call | What the display receives |
| --- | --- | --- |
| Native, expanded or predicate first | Test 90. The exception becomes an error before the nested call returns. | 65, error |
| Flag first | Skip the test. The original delivery returns and requests completion. | 65, completion |

This deliberately goes beyond the ordinary threshold predicate. With a pure threshold both displays still receive 65 and completion. Logging the predicate calls reveals the difference earlier. A second test completes the source during delivery of 65. The first receiver has already recorded the match, so it completes without reporting absence.

The [16 tests](../examples/verify-min-16.mts) also check source lifetimes, independent indices on repeat subscriptions, object identity, cancellation during delivery and the shared reader in the opening table. The implementation experiment uses the deprecated [`Subscriber` constructor](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/Subscriber.ts) to expose the connection order in this version. For application code use `first` and `last`.

**One name can hide three operations. One connection mechanism can support two different behaviors.** Removing a name from our vocabulary and removing work from an execution are separate decisions.

Run `node --test examples/verify-min-16.mts` after the [one-time installation](../README.md#run-the-examples).

[Next — MIN-17, Expressive Power versus Execution Efficiency](MIN-17.md)
