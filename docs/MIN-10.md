# MIN-10 — Distribution and Sharing

[Roadmap](ROADMAP.md) · [MIN-09](MIN-09.md) · [12 executable tests](../examples/verify-min-10.mts) · RxJS 7.8.2

**Research direction** — Hans Schenker

**Analysis and verification** — ChatGPT (OpenAI)

## Intuition

A sensor produces A two milliseconds after connection, B after five and completes after six. Three displays open the same Observable at 0, 4 and 8 ms. Each stays until it receives completion.

The first display shows A at 2 and B at 5, then finishes at 6. The second shows A immediately at 4, then B at 5 and finishes at 6. **Can we predict what the third display will show?**

<details>
<summary>Reveal the missing decision</summary>

The second display tells us that A was replayed. It tells us nothing about what survives completion. The third display could receive B and completion immediately at 8, or wait for a new A at 10.

</details>

## Specification

Use a cold sensor and a virtual clock. Each row uses one Observable description for all three displays. The first display sees the same trace throughout. Read “end” as normal completion.

| Distribution policy | Second display opens at 4 | Third display opens at 8 | Sensor connections |
| --- | --- | --- | --- |
| Independent executions | A at 6, B at 9, end at 10 | A at 10, B at 13, end at 14 | 0–6, 4–10, 8–14 |
| `share()` | B at 5, end at 6 | A at 10, B at 13, end at 14 | 0–6, 8–14 |
| `share` with a one-value replay connector and default resets | A at 4, B at 5, end at 6 | A at 10, B at 13, end at 14 | 0–6, 8–14 |
| `shareReplay(1)` | A at 4, B at 5, end at 6 | B and end at 8 | 0–6 |

The last two rows agree until the third observer arrives. Changing the connector lets a newcomer see the latest reading. **The reset policy decides whether a future observer can still find that connector.**

## Can a projection share an execution?

Let each sensor connection produce a fresh object. Two observers join before the first reading. We want one connection and the same object reference delivered to both.

At [Levels A and B](MIN-02.md), each observer starts its own execution. Each `mergeMap` owns its own active subscriptions and queue. The pure projections have no route to the other observer. Even if both return the same cold Observable, each subscribes to it separately. A second connection produces another object. Skipping that connection leaves the second observer with no way to obtain the first object's reference.

Adding [`scan`](MIN-05.md) with an immutable seed lets each observer remember its own history. We still need a way to distribute one execution across subscriptions. Supplying an already shared sensor would give us that capability in the input.

## Level C — Expand the replay policy

Allow configurable [`share`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/share.ts) with Boolean resets and a factory for a fresh [`ReplaySubject(1)`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/ReplaySubject.ts). Only `share` manages the connection and feeds the connector. This is the specialization used by [`shareReplay({ bufferSize: 1, refCount })`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/shareReplay.ts) with no time limit on replay.

```ts
const replayOne = <T,>(source$: Observable<T>, refCount: boolean): Observable<T> =>
  source$.pipe(share({
    connector: () => new ReplaySubject<T>(1),
    resetOnError: true,
    resetOnComplete: false,
    resetOnRefCountZero: refCount
  }))
```

| Event | Decision |
| --- | --- |
| First observer arrives | Open one source connection |
| Another observer joins while active | Replay the latest value synchronously if available, then distribute future readings to both |
| Source fails | Report the error to current observers. A later observer starts fresh. |
| Source completes | Retain the last value, if any, and completion. A later observer receives them immediately. |
| Last observer leaves while the source is active | With `true`, disconnect and discard the buffer. With `false`, stay connected. |

Build the shared result **once** and give it to both displays. In `defer(() => replayOne(sensor$, true))`, each subscription builds its own shared result and opens a separate connection.

### A reading nobody saw

Add C at 8 and move completion to 9. The first display opens at 0 and closes at 4. The second opens at 3 and closes at 6. Both cancellations are silent. The first sees A at 2. The second receives A at 3 and B at 5. Nobody is watching at 8.

| Policy | Sensor connections | Third display opens at 10 |
| --- | --- | --- |
| `refCount: false` · the default in `shareReplay(1)` | 0–9 | C and completion at 10 |
| `refCount: true` | 0–6, 10–19 | A at 12, B at 15, C at 18, completion at 19 |

The first departure leaves one observer, so both policies keep the sensor running. The last departure exposes the difference. With `false`, the connector receives C even with no displays open. On a source that never ends, the connection can remain active indefinitely.

## Verification — Who received completion?

Try a sensor that emits A and completes in the same virtual millisecond, two milliseconds after connection. Compare these workflows in separate runs with one display at 0 and another at 4.

```ts
const takeBefore$ = replayOne(sensor$.pipe(take(1)), true)
const takeAfter$ = replayOne(sensor$, true).pipe(take(1))
```

| Workflow | First display | Second display | Sensor connections |
| --- | --- | --- | --- |
| Take once for the shared execution | A and end at 2 | A and end at 4 | 0–2 |
| Take once per display | A and end at 2 | A and end at 6 | 0–2, 4–6 |

In the first workflow, `take(1)` sends completion **into** the replay connector. In the second, `take(1)` completes the display and drops its subscription while the sensor is still delivering A. The observer count reaches zero before the sensor can deliver completion. The connector resets. Keep one extra display subscribed through completion and the cached A survives again.

The [tests](../examples/verify-min-10.mts) also open a second display from inside the first display's handling of A. With `share()`, it gets B next. With replay, it receives the very same A object before its subscription call returns. Both use one source connection.

Run `node --test examples/verify-min-10.mts` after the [one-time installation](../README.md#run-the-examples).

## Finding

**Who shares the work, what can a newcomer see, and when do we start afresh?** These decisions explain one-value replay. The construction takes distribution and a replay connector as given. It leaves open which smaller operations could supply them. [MIN-11 — The Minimal Generating Set](MIN-11.md) gathers the evidence across the experiments.
