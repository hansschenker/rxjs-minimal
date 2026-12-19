# MIN-11 — The Minimal Generating Set

[Roadmap](ROADMAP.md) · [MIN-10](MIN-10.md) · [16 executable tests](../examples/verify-min-11.mts) · RxJS 7.8.2

**Research direction** — Hans Schenker

**Analysis and verification** — ChatGPT (OpenAI)

## Intuition

A display opens at 0 ms. Its sensor sends A at 1 and B at 3. The sensor disconnects at 3. The display shows the pair at 8.

A second display opens at 5, **after the sensor has disconnected**. Can it receive the same pair at 8 without replay and without a second sensor connection?

<details>
<summary>Predict the answer before opening</summary>

Yes. The first display is still connected to the workflow. Both displays can share the timer that is holding the report. The pair has yet to reach either display. If the first display leaves at 4 and nobody else is watching, the timer is cancelled. A display opening at 5 starts a fresh measurement.

</details>

To investigate a minimal generating set, give the workflow a precise job. First build it with a proposed set. Then remove one operation at a time and ask whether **any** composition of the remaining operations can still do that job.

## Specification — One shared measurement

Use an on-demand sensor with independent executions. Its readings can be fresh objects that look alike. Keep the original references.

| Event | Required behavior |
| --- | --- |
| First display opens | Emit `waiting` immediately, then connect to the sensor once. Leaving during `waiting` prevents the connection. |
| First reading A | Remember A silently. |
| Second reading B | Decide on `pair(A, B)` and release the sensor immediately, even if it would stay open. |
| Sensor completes before B | Decide on `incomplete`. |
| Sensor fails before B | Decide on `fault` with the original error. |
| Five virtual milliseconds after a decision | Deliver the report to every connected display and complete. Silence alone never starts this wait. |
| Another display joins | Share the run in progress. Replay nothing. |
| Last display leaves | Cancel the sensor or pending delivery silently. After cancellation or completion, the next display starts afresh. |

Compare values, reference identity, delivery order and times, completion, and the number and duration of sensor connections. Use ordinary non-reentrant sensor notifications and observers, allowing cancellation during delivery. The scheduler runs actions in virtual time. The experiment makes no claim about every possible ordering of nested callbacks or teardown effects.

## What counts as a building block?

For this experiment, count each of the following seven operations once, however often we use it.

| Operation | Permitted form | Contribution |
| --- | --- | --- |
| [`of`](MIN-03.md) | Zero or more ordinary values, synchronous | Supply a value, a sequence of records or an empty inner |
| [`mergeMap`](MIN-04.md) | Observable results, default concurrency or a positive integer limit | Connect stages and choose which values pass |
| [`scan`](MIN-05.md) | Immutable state per subscription | Carry A into the step receiving B |
| [`materialize`](MIN-09.md) | Wrap source notifications | Let a failure or early completion decide the report |
| [`dematerialize`](MIN-06.md) | Interpret valid notification records | End the sensor branch at the decision |
| [`timer`](MIN-07.md) | One tick after a strictly positive delay on the supplied scheduler | Deliver later |
| [`share`](MIN-10.md) | Default `share()` at the output | Distribute one run to overlapping observers |

This is a separate vocabulary for testing [H2](ROADMAP.md#hypotheses). No other RxJS operation comes for free. In particular `of()` supplies the empty sequence here. We count public operations, so `share()` includes its own internal connection management.

As in [MIN-02](MIN-02.md), allow finite compositions with `pipe`, ordinary data, and pure, total, terminating functions. Allow at most one sensor connection per run. It is the only external input. A projection may capture its input but cannot subscribe, read a clock, mutate state or inspect Observable internals. Exclude feedback, extra producers, custom Observables, Subjects, hidden scheduling and throws. Only `timer` may use the scheduler. The reference and test harness can use the full API.

## Construction — Separate the decision from its delivery

The [executable example](../examples/verify-min-11.mts) first calls `materialize()` and then `scan(update, { kind: 'waiting' })`. The transition follows the table above. A projection returns `of()` for an unfinished measurement and `of(report)` for a decision. The seed initializes memory. It sends nothing to a display.

A report is ready, but an open sensor could keep sending readings. To release it, issue a normal completion right after the first report.

```ts
const stopWithCompletion: Stop = source$ =>
  source$.pipe(
    mergeMap(value => of({ kind: 'N', value } as const, { kind: 'C' } as const)),
    dematerialize()
  )
```

Place the five-millisecond wait downstream of that boundary. The report starts a timer. The completion closes the sensor branch while the timer remains active.

```ts
const waiting$ = of<Display<T>>({ kind: 'waiting' })
const delayed$ = stopWithCompletion(reports(sensor$)).pipe(
  mergeMap(report => timer(5, clock).pipe(mergeMap(() => of(report))))
)

const display$ = of(waiting$, delayed$).pipe(
  mergeMap(stage$ => stage$, 1),
  share()
)
```

The queue delivers `waiting` before starting the measurement. Build `display$` once. A display joining at 5 shares the pending delivery because `share()` follows the timer.

### Does it matter where we stop?

Use familiar names to move just one boundary. Let the sensor send A at 1 and B at 3, then stay open.

| After `reports(sensor$)` | Observer | Sensor connected |
| --- | --- | --- |
| `take(1), delay(5, clock)` | Pair and completion at 8 | 0–3 |
| `delay(5, clock), take(1)` | Pair and completion at 8 | 0–8 |

The second version occupies the sensor for five unnecessary milliseconds. A test watching only the display would accept it.

## Removal test — Could the other six do the job?

Deleting a line from this implementation would tell us little. Instead, look for an observation that the remaining vocabulary cannot produce, even if we rearrange it.

| Remove | Experiment | What prevents a replacement? |
| --- | --- | --- |
| `of` | The sensor stays silent. Demand `waiting` at 0. | The only other producer ticks strictly later. A seed emits nothing and no source notification has arrived. |
| `mergeMap` | Demand `waiting` before connection and later a pair of previously unknown readings. | The remaining transformations follow one producer. Starting from the sensor loses the prefix. Starting from `of` or a timer leaves no operation that connects to the sensor. |
| `scan` | Send two fresh, unrelated objects in one synchronous turn. Require both references in one report. | A projection can capture A in a timer. B enters a different projection. A queue can admit B later, but passes no value from A's work to B's. An index cannot reconstruct A. Reading the sensor again would change the connection trace. |
| `materialize` | Compare failure at 2 with silence through 7. Only the failed run owes a fault report at 7. | An actual source error propagates through every remaining stage. No projection receives the failure as data. |
| `dematerialize` | Keep the sensor open after B. Require disconnection at B while the display stays connected. | No remaining operation can end that active branch on a value. A finished inner leaves an open outer connected, and a finished outer waits for an open inner. Pure functions cannot force an error here. |
| `timer` | Deliver A and B synchronously, then give the workflow no more events. | After the synchronous work returns there is nothing to resume it at 5. |
| `share` | Open the second display after release but before delivery. Require the same report object from one sensor run. | Each subscription gets independent state and timers. The second observer has no route to the first run's pending report. |

These are structural arguments under the stated rules. The set is **inclusion-minimal for this workflow**. Every proper subset loses a required observation. That conclusion leaves open whether a different vocabulary could do the job with fewer operations.

## Change the vocabulary — Can we remove `dematerialize` after all?

[Level B](MIN-02.md) already includes `throwError`. A failure can close an open branch. Could we use that ability without reporting a failure to either display?

By the time a report reaches the stopping step, `materialize` has already turned any real sensor error into a `fault` report. This leaves the error channel available for a local experiment. Replace just the stopping step.

```ts
const stopWithError: Stop = <T,>(source$: Observable<T>): Observable<T> =>
  source$.pipe(
    mergeMap(report => throwError(() => report)),
    materialize(),
    mergeMap(event => event.kind === 'E' ? of<T>(event.error) : of())
  )
```

The first projection sends the report as an error, ending that branch. The second `materialize` exposes the report in an E record and completes normally. The last projection extracts the original report. Even a sensor error that looks exactly like a successful pair stays inside its `fault` wrapper.

With Level B supplied, the second construction adds just **memory, terminal observation, a clock and distribution** through `scan`, `materialize`, `timer` and `share`. The earlier removal argument for `dematerialize` depended on excluding deliberate failure. This is a research experiment. In application code, `take(1)` expresses the stopping policy directly.

## Verification and finding

The [16 tests](../examples/verify-min-11.mts) compare both constructions and a reference using `pairwise`, `take(1)`, `defaultIfEmpty`, `catchError`, `delay`, `startWith` and `share` against independent predictions. They include synchronous object identity, early departure, cancellation during the wait and a new run after completion. The final test checks the two different sensor lifetimes above.

Run `node --test examples/verify-min-11.mts` after the [one-time installation](../README.md#run-the-examples).

**Minimal for which behavior, under which observations, with which operations already available?** This result covers one shared measurement. Selective cancellation of an inner, ignoring work while busy, replay and general multi-source coordination remain outside its scope. [MIN-12 — Semantic and Performance Verification](MIN-12.md) asks how to compare the cost of two constructions once we know where their behavior agrees.
