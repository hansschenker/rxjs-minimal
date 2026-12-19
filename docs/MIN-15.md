# MIN-15 — Value Transformation versus Observer Transformation

[Roadmap](ROADMAP.md) · [MIN-14](MIN-14.md) · [15 executable tests](../examples/verify-min-15.mts) · RxJS 7.8.2

**Research direction** — Hans Schenker

**Analysis and verification** — ChatGPT (OpenAI)

## Intuition

A reader has three scores ready, 65, 90 and 42. A display asks for the first score. Two implementations show 65, report completion and release the reader before `subscribe` returns.

**How many scores did the reader actually read?**

One implementation reads just 65. The other reads all three. Both pass the same five virtual-time tests, including the checks on when the source subscription ends.

## Specification — Three decisions inside `take(1)`

The source can send its first score during subscription or later. Give each display its own subscription unless sharing is explicit. Add no delay. If the source fails or completes before a score arrives, forward that terminal notification. If the display cancels, disconnect silently.

| Decision | Question | Rule |
| --- | --- | --- |
| Value selection | Which score gets through? | Keep the first. Ignore any further scores, including a second score sent during delivery. |
| Observer notification | What follows that score? | After delivering it, request completion. A cancellation or terminal event during delivery can settle the subscription first. |
| Subscription ownership | Who stops the reader? | Closing the display must close its connection to the reader in time to prevent the next cooperative read. |

For a map, [MIN-14](MIN-14.md) showed a value moving from `A` to `B` and the receiver being built from `Observer<B>` back to `Observer<A>`. Here both types are `number`. The output score is unchanged, yet the receiver must behave differently.

### 1. Select a value

```ts
scores$.pipe(mergeMap((score, i) => i === 0 ? of(score) : EMPTY))
```

This [Level A](MIN-02.md) projection chooses what one input contributes. If the source stays open after its readings, the display stays connected. Completing a singleton inner ends that inner. [MIN-06](MIN-06.md) added a way to interpret a completion record. Here we approach the same problem from the receiving end.

### 2. Build an observer

At subscription time, take the display's subscriber and prepare an observer for the reader. This implementation experiment permits a per-subscription flag, custom Observable construction and explicit subscription control. It goes beyond the restricted `mergeMap` vocabulary.

```ts
const firstObserver = <T,>(destination: Subscriber<T>): Observer<T> => {
  let seen = false
  return {
    next(value) {
      if (seen) return
      seen = true
      destination.next(value)
      destination.complete()
    },
    error: (error: unknown) => destination.error(error),
    complete: () => destination.complete()
  }
}
```

Set `seen` **before** delivery. If showing 65 causes the source to send 90 immediately, the flag already prevents a second delivery. A nested error or completion can still reach the display during delivery. The RxJS [destination subscriber](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/Subscriber.ts#L76-L130) ignores a subsequent completion request once it has stopped.

### 3. Connect the two lifetimes

The [experiment](../examples/verify-min-15.mts) uses the same observer in both cases. Only two lines change places inside the subscription function.

```ts
// Link first
const upstream = new Subscriber<T>(firstObserver(destination))
destination.add(upstream)
source$.subscribe(upstream)
```

```ts
// Link last
const upstream = new Subscriber<T>(firstObserver(destination))
source$.subscribe(upstream)
destination.add(upstream)
```

`destination.add(upstream)` makes the upstream subscription a child of the destination. If the destination closes, it closes its children. In the second version the child is still unknown to the destination when a synchronous source starts reading. The tests also check the compact version below. It has the same timing issue because [RxJS adds the returned subscription](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/Observable.ts#L204-L234) only when the source has returned.

```ts
new Observable<T>(destination => source$.subscribe(firstObserver(destination)))
```

The test uses the deprecated `Subscriber` constructor to isolate this ordering in 7.8.2. Native [`take(1)`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/take.ts#L48-L70) creates an operator subscriber whose [constructor links it to its destination](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/Subscriber.ts#L43-L59) before the source runs. Use `take(1)` in application code.

## Verification — Ask the reader as well as the display

When 65 is scheduled for 2 ms, both versions finish connecting at 0 ms. Both deliver 65, complete and detach at 2 ms, so a failure due at 5 ms never reaches the display. They also agree on empty completion, early failure and cancellation before the first score.

Move the score to **0 ms** with `cold('a--#')`. Both still pass. The [test source schedules its notifications](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/testing/ColdObservable.ts#L19-L50). Even at frame zero the subscription function returns before the scheduler delivers 65.

Now let the reader send 65 **inside the subscription function**. It checks `subscriber.closed` before each read and remains open after the loop unless cancelled. There is no scheduler or sharing in this experiment.

| Workflow | What the display receives | Is the reader closed when its first `next` returns? | Scores read | Result when `subscribe` returns |
| --- | --- | --- | --- | --- |
| Select index zero | 65 | No | 65, 90, 42 | Open until cancelled |
| Link last | 65, completion | No | 65, 90, 42 | Closed |
| Link first | 65, completion | Yes | 65 | Closed |
| RxJS `take(1)` | 65, completion | Yes | 65 | Closed |

Why does the late version still release the reader? [`Subscription.add`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/Subscription.ts#L116-L135) immediately runs a teardown added to a closed subscription. By then the two extra reads have already happened.

### Two cleanups in the same turn

The reader registers one cleanup before reading. It returns another when the loop finishes. The tests record both.

| Link first or native | Link last |
| --- | --- |
| Display receives 65 and completion. | Display receives 65 and completion. |
| Registered cleanup runs before control returns to the reader. | The reader still sees an open subscription. |
| The reader stops. Its returned cleanup runs as soon as RxJS receives it. | The reader processes 90 and 42. Both cleanups run when the late link is made. |

Unsubscription cannot interrupt arbitrary JavaScript. The reader must check whether it should continue. A shared producer can also keep running for a second display. The tests verify that one display can complete on the first score while another receives both scores over a single source connection.

The remaining checks cover repeated subscriptions, payload identity, cancellation during delivery and nested value, error and completion notifications. These observations establish the illustrated cases. The adapter is a teaching example.

**A value rule decides what gets through. An observer decides what to tell the next stage. The subscription determines whether the preceding stage can stop in time.**

Run `node --test examples/verify-min-15.mts` after the [one-time installation](../README.md#run-the-examples).

[Next on the roadmap — MIN-16, Compositional Minimalism versus Implementation Minimalism](ROADMAP.md)
