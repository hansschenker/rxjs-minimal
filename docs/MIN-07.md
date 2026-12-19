# MIN-07 — Time and Scheduling

[Roadmap](ROADMAP.md) · [MIN-06](MIN-06.md) · [22 executable tests](../examples/verify-min-07.mts) · RxJS 7.8.2

**Research direction** — Hans Schenker

**Analysis and verification** — ChatGPT (OpenAI)

## Intuition

An on-demand sensor produces A one millisecond after connection, B after three and completes after four. You ask to wait five milliseconds. What should wait?

| Intention | Source connected | A | B | Result completes |
| --- | --- | --- | --- | --- |
| Wait before connecting · `subscribeOn(s, 5)` | 5–9 | 6 | 8 | 9 |
| Hold each reading · `delay(5, s)` | 0–4 | 6 | 8 | 8 |
| Hold each notification · `observeOn(s, 5)` | 0–4 | 6 | 8 | 9 |

All three observers receive **A at 6 and B at 8**. To identify the policy, we also need to know when the source ran and when the result ended.

Now change just the ending. The sensor **fails** four milliseconds after connection. Which observer loses both readings?

<details>
<summary>Reveal the three outcomes</summary>

With `delay`, the error arrives at 4 and cancels both pending deliveries. With `observeOn`, the sensor fails at 4 but the observer receives A at 6, B at 8 and the error at 9. With `subscribeOn`, the sensor itself starts at 5 and fails at 9. The last two observers see identical notifications.

</details>

## Specification

Subscribe to the result at 0. Use one connection to the sensor per observer, no implicit sharing, a fixed positive duration and a virtual scheduler `s` that runs equal-time actions in scheduling order. Treat the times as virtual milliseconds.

| Policy | What starts a wait? | What happens when the source completes? |
| --- | --- | --- |
| Activation | The observer subscribes | Forward completion when it occurs |
| Values | Each `next` starts its own wait | Finish once all pending readings have been delivered. With none pending, forward completion immediately. |
| Notifications | Each `next`, `error` or `complete` starts its own wait | Deliver completion after its own wait |

Cancellation is silent. It releases this observer's connection and scheduled work. Cancel at 3 on a source that would emit at 1 and finish at 2. With delayed activation the sensor never starts. With either delivery policy the sensor has already finished. All three observers see silence.

### Can the restricted vocabulary wake up later?

Give [Levels A and B](MIN-02.md) just `of('A')` and ask for A at 5. At frame 0 all the available work is synchronous. A projection can emit now, finish, fail, or leave a branch open forever. A queue can wait for an inner to finish. Once the synchronous work has returned, **what will cause the next step at 5?**

No permitted operation registers a future action. Even `defer` runs its factory on subscription. Without another timed input, nothing can restart the computation at 5. The timed inners in [MIN-04](MIN-04.md) already supplied that capability.

## Level C — Add one scheduled tick

Use [`timer(ms, s)`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/timer.ts) as a Control Observable. Each subscription asks the scheduler for one tick after `ms`. The tick releases whatever the projection captured. The projections below use only `mergeMap` and `of` around that timer.

### 1. Start the source on the tick

```ts
const startLater = <T,>(source$: Observable<T>, ms: number, s: SchedulerLike): Observable<T> =>
  timer(ms, s).pipe(mergeMap(() => source$))
```

The timer is the outer source. Until its tick, there is no sensor subscription. For a **live** sensor without replay, readings A at 1 and B at 3 are gone by the time we connect at 5. A reading C at 6 arrives immediately at 6. Waiting to connect can change **which** readings we receive.

### 2. Start a tick for each value

```ts
const delayValues = <T,>(source$: Observable<T>, ms: number, s: SchedulerLike): Observable<T> =>
  source$.pipe(mergeMap(value => timer(ms, s).pipe(mergeMap(() => of(value)))))
```

The sensor is now the outer source. A starts its wait at 1, B at 3. When the sensor completes at 4, [`mergeMap`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeInternals.ts) waits for both inners to finish. B and completion reach the observer together at 8. An error at 4 would end the workflow immediately.

Change the outer concurrency limit to one. B must wait until 6 **to start its timer**. Its delivery moves from 8 to 11. The duration stayed at five. The admission policy changed.

RxJS implements [`delay`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/delay.ts) through [`delayWhen`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/delayWhen.ts). Our shorter experiment relies on a one-shot timer. A repeating Control Observable would send the same reading repeatedly.

### 3. Start a tick for every notification

Reuse [MIN-06](MIN-06.md). Turn the source's terminal notification into an ordinary record, apply exactly the same waiting rule, then restore the original notification.

```ts
const delayNotifications = <T,>(source$: Observable<T>, ms: number, s: SchedulerLike): Observable<T> =>
  delayValues(source$.pipe(materialize()), ms, s).pipe(dematerialize())
```

An error record at 4 can now **wait alongside** the records for A and B. Its timer expires at 9. Native [`observeOn`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/observeOn.ts) schedules each delivery directly. The records show how the same behavior arises in these traces.

## Verification

The [tests](../examples/verify-min-07.mts) compare each candidate and native operator against independent predictions for notifications and source lifetimes. Six inputs exercise each policy, including empty completion, a live source and cancellation before and after the first delivery. Four further experiments check queued waits, finalization order, zero delay and sharing.

### A counterexample inside frame 5

Schedule activation of a synchronous `of('A')` at 5. Attach `finalize` to the source to record when it releases its resources. Every entry in this table occurs at 5.

| Workflow | First | Second | Third |
| --- | --- | --- | --- |
| Native [`subscribeOn`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/subscribeOn.ts) | A | Observer completes | Source releases |
| `startLater` | A | Source releases | Observer completes |
| `startWithTerminals` below | A | Observer completes | Source releases |

In `startLater`, the timer is still delivering its tick when the entire sensor execution finishes. The sensor releases its resources before the timer can complete. Only then can the merge complete. For this case we can forward completion **during** the tick by carrying it out of the inner as a record.

```ts
const startWithTerminals = <T,>(source$: Observable<T>, ms: number, s: SchedulerLike): Observable<T> =>
  timer(ms, s).pipe(mergeMap(() => source$.pipe(materialize())), dematerialize())
```

This restores the observed order in the test. The first rewrite already shows why matching every marble and subscription frame cannot establish full equivalence.

### Two more predictions

- **Does zero delay mean synchronous delivery?** With an idle `queueScheduler`, the observer receives A and completion before `subscribe` returns. With the test scheduler, `subscribe` returns first. Both deliveries still occur at frame 0.
- **Can a late observer receive A without replay?** Join at 2, after A was produced at 1 but before delivery at 6. With `share(), delay(5, s)`, the late observer only gets B. With `delay(5, s), share()`, both observers get A and B. They share the pending delivery. Each workflow connects to the sensor just once.

Run `node --test examples/verify-min-07.mts` after the [one-time installation](../README.md#run-the-examples).

## Finding

**Ask what starts the wait, what the tick releases, and who can cancel it.** A scheduler supplies the opportunity to act later. The placement of the timer determines whether that opportunity starts a subscription, delivers a value, or delivers a terminal notification. [MIN-08 — Source Coordination](MIN-08.md) asks what should trigger delivery when two sources contribute values.
