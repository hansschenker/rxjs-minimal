# MIN-06 — Lifetime and Cancellation

[Roadmap](ROADMAP.md) · [MIN-02](MIN-02.md) · [MIN-03](MIN-03.md) · [MIN-05](MIN-05.md) · [Verification tests](../examples/verify-min-06.mts) · RxJS 7.8.2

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

## Level C experiment 1 — Request completion after the first value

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

## Verification against native `take(1)`

The [16 executable tests](../examples/verify-min-06.mts) use native `take(1)` as the reference. The first six compare the reference and both candidates in this chapter with independent expected output and subscription traces. Times below are virtual milliseconds from subscription.

| Input or action | Expected result for all three | Subscription ends |
| --- | --- | --- |
| A at 2, B at 5, source stays open | A and completion at 2 | 2 |
| A at 2, error at 5 | A and completion at 2 | 2 |
| Empty completion at 2 | Completion at 2 | 2 |
| Error at 2 | Error at 2 | 2 |
| Cancel at 3, A due at 4 | Silence | 3 |
| Source silent, cancel at 5 | Silence | 5 |

A control test confirms that index selection alone delivers the late error. Other tests check synchronous teardown, a second subscription to the same description, a completion-shaped payload, cancellation inside `next`, sharing, and three forms of synchronous feedback. The test harness can use the full RxJS API. Each candidate declares its own extension to the restricted vocabulary.

### A counterexample within a single instant

Suppose a `Subject` emits A. While handling A, the observer calls `source.complete()` and records when that call returns. This is reentrant completion. Compare the reference with the first candidate. They deliver A and complete in the same virtual frame. The nested calls occur in different orders.

| Order | Native `take(1)` | `takeOne` candidate |
| --- | --- | --- |
| 1 | Enter `next(A)` | Enter `next(A)` |
| 2 | Observer receives `complete` | Control returns from `source.complete()` to `next(A)` |
| 3 | Control returns from `source.complete()` to `next(A)` | Observer receives `complete` after `next(A)` returns |

Native `take(1)` forwards the nested source completion immediately. In the candidate, `mergeMap` still has an active inner. That inner can send its completion record only once the first delivery returns. The counterexample test **passes by asserting the two different orders**. The feedback tests for a second value and for an error agree with the native behavior.

Now let the observer call `subscription.unsubscribe()` as soon as `source.complete()` returns, still inside `next(A)`. The native observer has already received completion. The candidate loses its chance to send the second record. **A difference in order becomes a missing notification.**

## Level C experiment 2 — Make source completion visible to the projection

Can the projection see that the source itself has just finished? Add [`materialize`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/materialize.ts) before `mergeMap`. Each source notification now travels as a record. Pass real completion and error records straight through, regardless of index. For the first reading, keep the extra completion record from experiment 1.

```ts
import { materialize, type ObservableNotification } from 'rxjs'

const takeOneWithTerminals = <T,>(source$: Observable<T>, concurrent = Infinity): Observable<T> =>
  source$.pipe(
    materialize(),
    mergeMap((event, index): Observable<ObservableNotification<T>> => {
      if (event.kind !== 'N') return of(event)
      return index === 0 ? of(event, { kind: 'C' } as const) : EMPTY
    }, concurrent),
    dematerialize()
  )
```

While the first inner is delivering A, `source.complete()` produces a completion record. With default concurrency, `mergeMap` immediately starts a second inner. Its record reaches `dematerialize` during the nested call. Completing downstream tears down the first inner, so its pending completion record never reaches the observer.

| During `next(A)` the observer… | Native `take(1)` | Experiment 1 | Experiment 2, default concurrency |
| --- | --- | --- | --- |
| Sends B | Suppress B | Suppress B | Suppress B |
| Sends an error | Error during nested call | Same | Same |
| Completes the source | Complete during nested call | Complete after `next(A)` returns | Complete during nested call |
| Completes the source, then cancels | Completion already delivered | No completion delivered | Completion already delivered |

### Change just one parameter

Set `concurrent` to 1 in experiment 2. The terminal record now waits behind A, following the queue policy from [MIN-04](MIN-04.md). When delivery of A returns, the first inner sends its own completion record and closes the result before the queue can drain. Even a **nested source error** now yields normal completion. This deliberately failing rewrite has its own test that asserts the unexpected outcome.

The distinction matters because `materialize` makes terminal events subject to the same admission decisions as other values. `dematerialize` can act only on records that reach it.

## Run the tests

From the repository root with Node.js 24, run the following commands.

```bash
npm install --no-save --no-package-lock rxjs@7.8.2
node --test examples/verify-min-06.mts
```

## Finding

The first extension supplies early normal completion for the ordinary cases. The second also preserves the nested order in the tested cases, provided it can admit the terminal record immediately. These traces establish neither universal equivalence nor the weakest sufficient primitive. Use `take(1)` in application code.

[Next on the roadmap — MIN-07, Time and Scheduling](ROADMAP.md)
