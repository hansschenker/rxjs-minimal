# MIN-09 — Errors and Completion

[Roadmap](ROADMAP.md) · [MIN-08](MIN-08.md) · [19 executable tests](../examples/verify-min-09.mts) · RxJS 7.8.2

**Research direction** — Hans Schenker

**Analysis and verification** — ChatGPT (OpenAI)

## Intuition

A sensor sends A at 2 ms. At 5 ms it either completes or fails. A backup sensor can deliver B two milliseconds after you connect. Both sensors need the same port.

If the first sensor fails at 5, when should the backup start? “At 5” leaves one question open. **Has the first sensor released the port yet?**

## Specification

Compare two instructions for the same input. Append a final value Z on success, or connect to a fixed backup on failure. The sources supply the timing. Neither instruction adds a scheduler or shares a subscription.

| After A at 2 ms | `endWith('Z')` | `catchError(() => backup$)` |
| --- | --- | --- |
| Complete at 5 | Z and completion at 5 | Complete at 5 |
| Fail at 5 | Forward the error at 5 | Connect at 5, receive B at 7, then follow the backup until it ends |
| Observer cancels at 4 | Disconnect silently at 4 | Disconnect silently at 4 |

The backup replaces the failed source once. If it fails, its own error reaches the observer. Cancelling while waiting for B releases the backup without sending completion.

## Level B — A queue can act on success

A `mergeMap` projection receives values. It never receives the source's `complete` or `error` as arguments. Yet we can already append Z at [Level B](MIN-02.md). Use the [queue policy](MIN-04.md) to connect to two sources in order.

```ts
const followWith = <T, U>(source$: Observable<T>, next$: Observable<U>): Observable<T | U> =>
  of(source$, next$).pipe(mergeMap(inner$ => inner$, 1))

followWith(source$, of('Z'))
```

Normal completion of the first inner frees the slot for the second. This is the idea behind [`endWith`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/endWith.ts). Even a source that completes without a value triggers Z. An error ends the entire result and cancellation abandons pending work.

Could the queue start the backup **only on failure**? Take a supplied source that emits no values and can either fail or stay silent. The workflow must connect and wait. In the restricted vocabulary, an actual error from that connection propagates through every enclosing `mergeMap`, whether the source is outer or inner. `throwError` can produce an error and `defer` can postpone construction. Neither can intercept that error to continue with B.

## Level C — Let a projection see the failure

Add just [`materialize`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/materialize.ts). It wraps values as N records, sends either E for failure or C for success, then completes normally. Cancellation produces no record. We can now select a replacement by inspecting the record.

```ts
type Recover = <T>(source$: Observable<T>, fallback$: Observable<T>) => Observable<T>

const recoverImmediately: Recover = (source$, fallback$) =>
  source$.pipe(
    materialize(),
    mergeMap(event => {
      if (event.kind === 'N') return of(event.value)
      return event.kind === 'E' ? fallback$ : EMPTY
    })
  )
```

The backup's subscription starts as soon as E arrives. The virtual times in the table match. Now let the backup produce B synchronously and log the order within that one instant.

| Workflow | First | Second | Third | Fourth |
| --- | --- | --- | --- | --- |
| Native `catchError` | Release port | Open backup | Deliver B | Complete |
| Immediate projection | Open backup | Deliver B | Complete | Release port |

[`catchError`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/catchError.ts) calls the **selector** while handling the error. It waits for the failed subscription's teardown before **subscribing** to the selected Observable. The immediate projection subscribes while `materialize` is still delivering E. Make the backup check the port on subscription and the difference becomes visible to the observer. Native recovery delivers B. The candidate reports a busy port.

## Can the queue restore the order?

Queue a marker R after the materialized source. Both E and C now lead to normal completion, so R can follow either one. How can R tell which occurred? Borrow the two indices from [MIN-05](MIN-05.md). Count every record at the first projection and drop **only E**. Count the surviving records at the second projection.

| Source | First projection sees | Second projection sees | Indices at R | Decision |
| --- | --- | --- | --- | --- |
| A then complete | N, C, R | N, C, R | 2 and 2 | Finish |
| A then fail | N, E, R | N, R | 2 and 1 | Start backup |

```ts
const recoverAfterRelease: Recover = (source$, fallback$) =>
  followWith(source$.pipe(materialize()), of({ kind: 'R' } as const)).pipe(
    mergeMap((event, i) => event.kind === 'E' ? EMPTY : of({ event, i })),
    mergeMap(({ event, i }, j) => {
      if (event.kind === 'N') return of(event.value)
      return event.kind === 'R' && i !== j ? fallback$ : EMPTY
    })
  )
```

For a later failure, [`mergeInternals`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeInternals.ts) drains the queue during inner finalization, after releasing the source. For a failure **during subscription**, the outer `of` is still delivering its first Observable. It can offer the marker Observable only after the first `subscribe` call returns, by which time the source's synchronous teardown has run.

Each subscription has its own indices. Assume ordinary payloads and indices within JavaScript's safe integer range. The gap remembers one bit, whether failure occurred. It discards the error object, so this construction targets a fixed backup.

### What did waiting for R change?

The backup can now open the port. Two experiments expose the cost of waiting.

- **The source succeeds.** Native `catchError` completes the observer and then releases the source. The two-index construction releases the source first because it waits for R even on success.
- **The source fails while the observer is handling A.** The backup emits B and completes immediately. Native recovery delivers B and completes before control returns to the observer's handling of A. The two-index construction delivers B, but completion waits until the handler returns. Its last `mergeMap` still has an active inner delivering A.

## Level C — Let completion close the queue

Reuse [`dematerialize` from MIN-06](MIN-06.md). Can we make R reachable **only after failure**? If so, we can drop both indices.

```ts
const recoverWithTerminals: Recover = (source$, fallback$) =>
  followWith(source$.pipe(materialize()), of({ kind: 'R' } as const)).pipe(
    mergeMap(event => {
      if (event.kind === 'E') return EMPTY
      return event.kind === 'R' ? fallback$.pipe(materialize()) : of(event)
    }),
    dematerialize()
  )
```

| Record | Decision | Consequence |
| --- | --- | --- |
| N | Forward it | Deliver the reading |
| C | Forward it | Complete immediately and close the queue before R |
| E | Suppress it | The materialized source finishes normally, releasing the port and allowing R |
| R | Subscribe to the materialized backup | Forward its values and its own terminal event |

The backup's records go straight to `dematerialize`. A backup error therefore reaches the observer. Its completion can also end the result during delivery of A, even while the last `mergeMap` still has work in progress.

## Verification and finding

The [tests](../examples/verify-min-09.mts) check notifications, both subscription spans, empty and failing backups, cancellation, overlapping observers, marker-shaped payloads and the port example. The third construction matches native recovery in the tested cases, including both ordering experiments above. It assumes a fixed backup. A selector that uses the error or resubscribes to the caught workflow is outside this experiment.

**Seeing a failure, releasing the source and completing the result are three separate steps.** Use `catchError` in application code. These experiments explain a fixed recovery policy and expose limits of the rewrites.

Run `node --test examples/verify-min-09.mts` after the [one-time installation](../README.md#run-the-examples).

[Next on the roadmap — MIN-10, Distribution and Sharing](ROADMAP.md)
