# MIN-04 — Concurrency and Flattening Policies

[Roadmap](ROADMAP.md) · [MIN-03](MIN-03.md) · [21 executable tests](../examples/verify-min-04.mts) · RxJS 7.8.2

**Research direction** — Hans Schenker

**Analysis and verification** — ChatGPT (OpenAI)

## Intuition

You request a preview of photo A. Before it appears, you select photo B. Do you want both previews as soon as each is ready, both in selection order, only the latest, or just the one already being prepared?

[MIN-03](MIN-03.md) asked how many values one input can produce. Here each preview can produce exactly one. **What should happen to A and B when B arrives while A is active?** That decision changes which work starts, which work stops, and which values you see.

## Specification

The outer source supplies requests. A projection describes the work for a request. Each inner subscription runs that work. Think about the moment a new request arrives.

| Intention | Decision while A is active | When is B projected? | RxJS |
| --- | --- | --- | --- |
| Allow overlap | Keep A and start B | Immediately, with capacity available | `mergeMap(project)` |
| Queue | Keep A and save B | When A finishes successfully | `concatMap(project)` |
| Only latest | Unsubscribe from A, then start B | Immediately after releasing A | `switchMap(project)` |
| Ignore while busy | Keep A and discard B | Never | `exhaustMap(project)` |

A limit of one active inner fits the last three rows. It tells us how many inners may run. We still need a rule for the incoming request and a rule for the active subscription.

### Predict the times

The outer source emits A at 1 ms, B at 3 ms and completes at 4 ms. A's inner emits `a` four milliseconds **after subscription** and completes one millisecond later. B's emits `b` after one millisecond and completes one millisecond later. The test supplies cold sources and a virtual clock. The operators add no delay or sharing.

| Policy | A subscription | B subscription | Deliveries | Result completes |
| --- | --- | --- | --- | --- |
| Allow overlap | 1–6 | 3–5 | `b` at 4, `a` at 5 | 6 |
| Queue | 1–6 | 6–8 | `a` at 5, `b` at 7 | 8 |
| Only latest | 1–3, cancelled | 3–5 | `b` at 4 | 5 |
| Ignore while busy | 1–6 | None | `a` at 5 | 6 |

Notice B in the queue. The outer subscription is already closed when B is projected at 6. The queue held the **request** for three milliseconds. The inner's own one-millisecond wait starts at 6.

Outer completion closes admission. The result completes once the admitted work has finished and the queue, if any, has drained. An unhandled outer or active inner error ends the result with an error. Observer cancellation ends it silently. Both release active subscriptions and abandon pending requests. Switching releases this workflow's connection to A. A shared producer can continue for another observer.

## Decomposition

[MIN-02](MIN-02.md) permits default `mergeMap` at Level A and a configurable concurrency limit at Level B. We supply the same timed work to each policy as input to the experiment. The restricted vocabulary does not create the clock. The reference operators and test instrumentation can use the full API.

The ordinary one-argument [`concatMap` implementation](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/concatMap.ts) actually delegates to the second expression.

```ts
requests$.pipe(concatMap(project))
requests$.pipe(mergeMap(project, 1))
```

[`mergeInternals`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeInternals.ts) counts active inners and queues excess inputs in arrival order. A positive integer limit bounds active subscriptions. It leaves the waiting queue unbounded. With a limit of two, a short B can free a place for C while A continues.

Can another limit select [`switchMap`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/switchMap.ts) or [`exhaustMap`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/exhaustMap.ts)? Consider just A and B above. A limit of one queues B. Any integer limit of two or more allows both. Neither choice cancels A or discards B. This rules out **changing the limit alone**. For switching we can go further by examining the lifetime of A.

### Can we imitate switching by hiding old values?

Let A stay silent and open. The switching trace still requires a connection to A at 1, a disconnection at 3 and delivery from B at 4. Filtering all of A's future values could imitate its silence. It would leave A connected.

There is a stronger obstacle here. Suppose the only asynchronous inputs are the supplied outer and its independent cold inners. Once a restricted Level A or B composition has subscribed to A, no permitted operation can selectively release that open subscription when B arrives. A never finishes, and an error or cancellation of the whole workflow would prevent B's delivery. This is the same lifetime obstacle explored in [MIN-06](MIN-06.md), now applied to just **one branch** of the workflow.

### Does projection always come first?

Suppose A is still running when B arrives, then C arrives after A finishes. The projection includes its zero-based index in each preview label.

```ts
requests$.pipe(exhaustMap(project))        // A0, C1
requests$.pipe(map(project), exhaustAll()) // A0, C2
```

`exhaustMap` makes the busy decision before calling the projection. B never consumes an index. In the second workflow `map` projects every request, including B. Even a pure function can expose the difference through C's label. If projecting B throws, the second workflow fails while the first continues. A rewrite must preserve **when the projection runs** whenever that affects observable behavior.

## Verification

The [tests](../examples/verify-min-04.mts) check expected notifications, subscription spans and projection calls. They run the queue cases with both `concatMap` and `mergeMap(project, 1)`.

- **A stays silent and open.** At the 8 ms cutoff, overlap has delivered `b` and is still waiting. Only latest delivered `b` and completed at 5. Queue and ignore are silent. The ordinary trace above distinguishes those last two.
- **A slot opens, an inner fails, or the observer leaves.** The tests check first-in, first-out admission with two slots, teardown of active work, and whether a queued C ever reaches the projection.
- **A is shared.** One workflow switches to B at 3. Another receives `a` at 5 from the same upstream subscription.
- **B arrives during delivery of `a`.** A synchronously produces `of('a', 'x')`. Handling `a` immediately sends B, whose inner is `of('b')`. Predict each result before reading the last table.

| Allow overlap | Queue | Only latest | Ignore while busy |
| --- | --- | --- | --- |
| `a, b, x` | `a, x, b` | `a, b` | `a, x` |

All four sequences happen within a single synchronous turn. An inner can still be active when another input arrives, even without a timer.

## Finding

**A concurrency limit answers “how many at once?” The flattening policy decides who waits, who starts and who loses a subscription.** The queue, active count and projection index all remember something. [MIN-05 — State and Memory](MIN-05.md) asks how much of that memory a projection can use.

Run `node --test examples/verify-min-04.mts` after the [one-time installation](../README.md#run-the-examples).
