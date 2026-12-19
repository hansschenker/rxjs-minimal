# MIN-06 — Lifetime and Cancellation

[Roadmap](ROADMAP.md) · [MIN-02](MIN-02.md) · [MIN-03](MIN-03.md) · [Verification tests](../examples/verify-min-06.mts) · RxJS 7.8.2

**Research direction** — Hans Schenker  
**Analysis and verification** — ChatGPT (OpenAI)

## Intuition

A sensor reports A at 2 ms. It fails at 5 ms. You asked for one reading. Should that later failure reach you?

With `take(1)`, you receive A and normal completion at 2 ms. Your subscription ends there. A rule that forwards only the value at index zero also delivers A, but it can still report the failure at 5 ms.

**Selecting one value answers “how many?” Ending the subscription answers “until when?”**

## Specification

For each subscription, connect to the supplied source once. Introduce no scheduler and no implicit sharing. For ordinary, non-reentrant notifications, the first event determines the outcome.

| First event | Downstream observer | Upstream subscription |
| --- | --- | --- |
| `next(A)` | Deliver A and then complete in the same turn, provided the observer remains subscribed | Release after completion |
| Source completes empty | Complete without a value | Release |
| Source errors | Forward the error | Release |
| Observer cancels | No terminal notification | Release immediately |
| Nothing happens | Remain silent | Stay connected until an event or cancellation |

Cancellation can also occur inside the observer's `next` handler. In that case the observer receives A and no subsequent completion. If other observers share the producer, closing one subscription can leave the producer running.

## The missing capability

[MIN-02](MIN-02.md) describes two restricted vocabularies. Under both, this candidate can suppress later values.

```ts
source$.pipe(mergeMap((value, index) => index === 0 ? of(value) : EMPTY))
```

The first inner finishes after emitting A. A later `EMPTY` finishes without emitting anything. Neither event completes the outer source. The [merge completion rule](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeInternals.ts) waits for outer completion, an empty queue and no active inners.

The additional capability we need is **early normal completion triggered by a value**. An unsubscribe request alone would release resources without telling an active observer that the result is complete.

## Level C experiment

Keep `mergeMap`, `of`, `EMPTY`, `pipe` and pure projection functions. Add one operator, `dematerialize`. The first projection now produces two ordinary records in order. One carries the reading and the other requests completion.

```ts
import { EMPTY, dematerialize, mergeMap, of, type Observable } from 'rxjs'

const takeOne = <T,>(source$: Observable<T>): Observable<T> =>
  source$.pipe(
    mergeMap((value, index) =>
      index === 0
        ? of({ kind: 'N', value } as const, { kind: 'C' } as const)
        : EMPTY
    ),
    dematerialize()
  )
```

| Step | What travels downstream | What changes |
| --- | --- | --- |
| `mergeMap` receives A | `{ kind: 'N', value: A }` | `dematerialize` delivers `next(A)` |
| The same synchronous inner emits again | `{ kind: 'C' }` | `dematerialize` calls `complete()` on the downstream subscriber |
| The subscriber finishes | No further notifications | RxJS tears down this subscription, including its connection to the source |

The **completion record** causes the result to complete. Waiting for the inner's own completion would leave the result open. Wrapping the payload also preserves a data value that happens to look like `{ kind: 'C' }`.

Why keep the index guard? The observer can synchronously send B back into the source while handling A. At that instant, the inner has delivered the first record and has yet to deliver the second. The index guard suppresses B during that interval. Each subscription gets its own index.

The reference implementation is [`take`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/take.ts). Follow [`dematerialize`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/dematerialize.ts) through [`observeNotification`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/Notification.ts) to [`Subscriber`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/Subscriber.ts) to see how the completion record becomes an actual notification and teardown.

## Verification

The [14 executable tests](../examples/verify-min-06.mts) use native `take(1)` as the reference. The first six compare each implementation with independent expected output and subscription traces. Times below are virtual milliseconds from subscription.

| Input or action | Expected result for both | Subscription ends |
| --- | --- | --- |
| A at 2, B at 5, source stays open | A and completion at 2 | 2 |
| A at 2, error at 5 | A and completion at 2 | 2 |
| Empty completion at 2 | Completion at 2 | 2 |
| Error at 2 | Error at 2 | 2 |
| Cancel at 3, A due at 4 | Silence | 3 |
| Source silent, cancel at 5 | Silence | 5 |

A control test confirms that index selection alone delivers the late error. Other tests check synchronous teardown, a second subscription to the same description, a completion-shaped payload, cancellation inside `next`, sharing, and three forms of synchronous feedback. The test harness can use the full RxJS API. Only the candidate has the Level C restriction.

### A counterexample within a single instant

Suppose a `Subject` emits A. While handling A, the observer calls `source.complete()` and records when that call returns. This is reentrant completion. Both implementations deliver A and complete in the same virtual frame, but the nested calls occur in different orders.

| Order | Native `take(1)` | `takeOne` candidate |
| --- | --- | --- |
| 1 | Enter `next(A)` | Enter `next(A)` |
| 2 | Observer receives `complete` | Control returns from `source.complete()` to `next(A)` |
| 3 | Control returns from `source.complete()` to `next(A)` | Observer receives `complete` after `next(A)` returns |

Native `take(1)` forwards the nested source completion immediately. In the candidate, `mergeMap` still has an active inner. That inner can send its completion record only once the first delivery returns. The final test **passes by asserting the two different orders**. The feedback tests for a second value and for an error agree with the native behavior.

## Run the tests

From the repository root with Node.js 24, run the following commands.

```bash
npm install --no-save --no-package-lock rxjs@7.8.2
node --test examples/verify-min-06.mts
```

## Finding

One additional operator recovers the required lifetime behavior for the ordinary cases tested. The nested completion trace rules out full equivalence when callback order is observable. The experiment identifies a missing capability. It leaves open which primitive is weakest and whether a different construction can also preserve reentrant order. Use `take(1)` in application code.
