# MIN-13 — Paul Taylor — The Universal flatMap Statement

[Roadmap](ROADMAP.md) · [MIN-12](MIN-12.md) · [10 executable tests](../examples/verify-min-13.mts) · RxJS 7.8.2

**Research direction** — Hans Schenker

**Analysis and verification** — ChatGPT (OpenAI)

## Intuition

Give me only `flatMap`. Can I build `map`? Now give me `map` and a way to merge inner Observables. Can I build `flatMap`?

Both directions look promising. Try a practical prediction. Request A is running. Request B arrives with an invalid address. We allow one active request at a time. **Can the invalid address prevent A from delivering its result?**

## What Taylor said

In a presentation about implementing RxJS operators, Paul Taylor discusses the design of RxJS 5. Three passages explain why this project starts with `flatMap` and then turns to `lift`.

| Recording | Argument in the talk |
| --- | --- |
| [01:24–02:04](https://www.youtube.com/watch?v=FwsITFVks38&t=84s) | Taylor describes operators as variations of flatMap. For a map, return a singleton. For a filter, choose between a singleton and an empty Observable. |
| [02:04–02:27](https://www.youtube.com/watch?v=FwsITFVks38&t=124s) | He extends the idea to all operators and points out the work of creating and consuming the extra inner Observables. |
| [02:43–03:44](https://www.youtube.com/watch?v=FwsITFVks38&t=163s) | He credits Erik Meijer with suggesting a different basis for implementation. Start with the output observer and build the input observer. |

Taylor gives examples and an architectural argument. The restrictions in [MIN-02](MIN-02.md) are **our** way of turning the broad statement into a testable question. In RxJS 7.8.2, [`flatMap`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/flatMap.ts) and `mergeMap` refer to the same function.

## Specification — Build in both directions

### From flatMap to familiar operators

Keep passing scores, then double them. The source sends 42, 65 and 90 at 1, 3 and 5 ms and completes at 7 ms. The predicate and doubling function are pure and independent of position. Each subscription starts a fresh run. No scheduler, sharing or feedback is added.

```ts
const passes = (score: number): boolean => score >= 60
const double = (score: number): number => score * 2

scores$.pipe(filter(passes), map(double))

scores$.pipe(
  mergeMap(x => passes(x) ? of(x) : EMPTY),
  mergeMap(x => of(double(x)))
)

scores$.pipe(mergeMap(x => passes(x) ? of(double(x)) : EMPTY))
```

All three deliver 130 at 3 ms, 180 at 5 ms and completion at 7 ms. The two reductions use only Level A operations. Count the inner subscriptions introduced by each rewrite.

| Score | Separate decisions | Combined decision |
| --- | --- | --- |
| 42 | `EMPTY` | `EMPTY` |
| 65 | `of(65)`, then `of(130)` | `of(130)` |
| 90 | `of(90)`, then `of(180)` | `of(180)` |
| Total | **5** | **3** |

A separate instrumented run counts each start, including the subscription to the reused `EMPTY`. With N scores and P passes, the two reductions start N + P and N inners respectively. Native [`filter`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/filter.ts) and [`map`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/map.ts) introduce zero per-score inner subscriptions. These counts explain one source of work. [MIN-12](MIN-12.md) measures elapsed time separately and shows why the two positions cannot always be combined.

**How far does this get us?** Suppose a source sends an unknown score and remains open. `take(1)` must deliver it, complete and disconnect. Every enclosing `mergeMap` still waits for that required source to finish, whether it is the outer source or an active inner. Empty inners, a queue and deferred construction cannot remove that obligation. An error ends the result abnormally. The [Level A and B argument](MIN-02.md#structural-obstruction-early-normal-completion) rules out universality under those restrictions. [MIN-06](MIN-06.md) shows what an added ability to request completion buys us.

### From familiar operators back to flatMap

In the discussion of Taylor's [2015 proposal](https://github.com/ReactiveX/rxjs/issues/60), [Ben Lesh](https://github.com/ReactiveX/rxjs/issues/60#issuecomment-120464567) describes flatMap using map followed by mergeAll. [André Staltz](https://github.com/ReactiveX/rxjs/issues/60#issuecomment-121064239) points out the reverse direction. In 7.8.2, [`mergeAll(limit)`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeAll.ts) actually calls `mergeMap(identity, limit)`. Using it to define `mergeMap` would take us back to our starting point in the implementation.

We can still test the behavior of the reverse rewrite. Here we allow `map`, `mergeAll` and supplied cold work. In the third workflow `defer` postpones calling `work` until the inner subscription starts.

```ts
requests$.pipe(mergeMap(work, limit))
requests$.pipe(map(work), mergeAll(limit))
requests$.pipe(map((x, i) => defer(() => work(x, i))), mergeAll(limit))
```

## Verification — What does the queue hold?

Use the [MIN-04](MIN-04.md) schedule. A arrives at 1 ms, B at 3 ms, then the request source completes at 4 ms. Relative to subscription, A delivers after four milliseconds and B after one. Each inner completes one millisecond after delivery.

With unlimited overlap all three deliver B at 4, A at 5 and completion at 6. With one slot all three deliver A at 5, B at 7 and completion at 8. Watch what happens **before** B starts.

| One slot | At 3 ms, what waits? | When does `work(B)` run? | If `work(B)` throws |
| --- | --- | --- | --- |
| `mergeMap(work, 1)` | Request B | 6 ms | A delivers at 5, error at 6 |
| `map(work), mergeAll(1)` | The inner returned for B | 3 ms | Error at 3 cancels A |
| `map` with `defer`, then `mergeAll(1)` | A deferred description for B | 6 ms | A delivers at 5, error at 6 |

The throw happens **while building** B's description. Returning an Observable that fails on subscription would move the failure to a different step. Cancel at 4 ms instead, using valid inputs. No workflow subscribes to B. Only the middle one has already called `work(B)`.

### An even smaller counterexample

Drop the limit and keep just A. During projection, call `requests.complete()` synchronously before returning `of('A')`. This deliberate feedback is outside the pure projection rules.

| Workflow | What the display receives | Why |
| --- | --- | --- |
| Direct | A, then completion | [`mergeInternals`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeInternals.ts#L43-L71) counts an active inner **before** it calls the projection. Completion waits. |
| Split | Completion alone | While `map` is projecting, `mergeAll` has received no inner. It can complete immediately. |
| Split with `defer` | A, then completion | `mergeAll` is already subscribed to the deferred inner when the projection completes the source. |

The tests assert the different outcomes. The deferred version agrees in these cases. We have no general equivalence proof.

**A decomposition can explain a name and still change when a decision happens.** To see how RxJS itself implements both `map` and `mergeMap`, follow the subscription from the display back to the source.

Run `node --test examples/verify-min-13.mts` after the [one-time installation](../README.md#run-the-examples).

[Next — MIN-14, Erik Meijer and the lift Abstraction](MIN-14.md)
