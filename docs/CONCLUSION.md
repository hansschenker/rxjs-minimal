# Final conclusion — Can flatMap implement every RxJS operator?

[RxJS Minimal](../README.md) · [MIN-01 through MIN-17](ROADMAP.md) · [Final experiments](MIN-17.md) · RxJS 7.8.2

**Research direction** — [Hans Schenker](https://github.com/hansschenker)

**Analysis and proposed reformulation** — [ChatGPT](https://chatgpt.com/) (OpenAI)

## Our verdict

Paul Taylor's [presentation on RxJS 5](https://www.youtube.com/watch?v=FwsITFVks38&t=84s) inspired the question we investigated. In our words, can we implement every other operator with `flatMap` if we are willing to pay the execution cost?

**Taylor's examples demonstrate a powerful way to compose reactive computations. The universal claim fails under the restrictions we tested.** The decisive example is `take(1)` on a source that stays open. Even with unlimited execution time, the restricted composition lacks a way to complete normally and detach after the first value.

[MIN-13](MIN-13.md#what-taylor-said) records the historical argument. We chose the restrictions in [MIN-02](MIN-02.md) to make that argument testable against RxJS 7.8.2, where [`flatMap` and `mergeMap` are the same function](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/flatMap.ts). Our verdict concerns what those operations can express. It makes no assumption about which cases Taylor personally considered.

## The decisive test needs no error

Connect at 0 ms. At 2 ms a sensor supplies a previously unknown reading A. Then it stays silent forever. Give each workflow its own subscription. Neither introduces a scheduler or sharing.

| Observation | `take(1)` | `mergeMap((x, i) => i === 0 ? of(x) : EMPTY)` |
| --- | --- | --- |
| At 2 ms | Deliver A and complete | Deliver A |
| Once delivery has finished | Detached from the sensor | Still connected |
| If the sensor instead fails at 5 ms | Already finished | Forward the error |

The first two rows are enough to distinguish the workflows. The third shows why the observer can receive a later error. `mergeMap` already propagates a source error while connected. Its projection runs on values, so it never gets to choose what to do with the error. In the `take(1)` case the connection has already ended.

**Selecting one value answers “how many?” Ending the subscription answers “until when?”** A separate cancellation request can detach a subscriber silently. To reproduce `take(1)`, the workflow must also tell an active observer that it completed normally.

### Why another layer of flatMap cannot fix this

Level A permits finite compositions of `mergeMap`, pure functions of values and indices, `of` and `EMPTY`. Level B also permits `NEVER`, `throwError`, `defer` and a concurrency limit. We exclude manual subscriptions, custom Observable construction, Subjects and mutable user state.

Any correct construction must obtain A from the sensor. If the sensor is the outer source, [the merge waits for it to complete](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeInternals.ts#L33-L49). If it is an active inner, the enclosing merge must wait for that inner. The same obligation passes through every enclosing merge. `EMPTY` finishes only its own inner. `throwError` can end the workflow with failure, whereas the required outcome is success.

That argument rules out the entire restricted vocabulary for this case. The [executable tests](../examples/verify-min-06.mts) illustrate the obstruction and what changes when we add capabilities.

## What the additional operations contribute

| Question | Finding |
| --- | --- |
| What can each input contribute? | [MIN-03](MIN-03.md) and [MIN-13](MIN-13.md) reproduce ordinary mapping and filtering with singleton or empty inners. [MIN-04](MIN-04.md) shows how a concurrency limit of one gives the queue policy of `concatMap`. |
| Can a value end the workflow? | In [MIN-06](MIN-06.md), `dematerialize` interprets a completion record after A. Adding `materialize` lets the projection see a source completion during delivery of A and preserve the tested order when terminal records are admitted immediately. |
| What happens on failure? | [MIN-09](MIN-09.md) separates observing an error, releasing the failed source and starting a replacement. Starting the backup before the original sensor releases its port can make recovery fail. |
| What else might a workflow need? | The experiments use [memory](MIN-05.md), [a scheduled tick](MIN-07.md), [coordination across inputs](MIN-08.md) and [sharing or replay](MIN-10.md). Switching also requires the ability to [release one active branch](MIN-04.md) while the workflow continues. |

## Our proposed reformulation

> **`flatMap` is a fundamental higher-order operation through which many reactive behaviors can be expressed by composition. Extending it with appropriate primitives for state, time, notification control, subscription lifetime and distribution considerably increases its expressive power, potentially at the expense of execution efficiency.**

To retain the word **all**, we propose a research hypothesis.

> All RxJS transformation operators may be expressible through compositions of `flatMap` and a sufficiently expressive set of explicitly defined supporting primitives, while preserving their complete observable behavior.

For that hypothesis to be informative, fix the permitted operations in advance. An unrestricted `new Observable(...)` can implement the target inside its subscription function, leaving the surrounding `flatMap` with no essential role. Compare values, timing, terminal notifications, connection and teardown order, cancellation and sharing. Include events that occur during delivery.

[MIN-11](MIN-11.md) found seven operations for one shared measurement. Under its rules, removing any one loses a required behavior. Which small set suffices across RxJS, and which of its members are indispensable, remain open questions.

## Composition, implementation and cost

Taylor's [`lift` proposal](https://github.com/ReactiveX/rxjs/issues/60) gives us a complementary way to look at the problem. [MIN-14](MIN-14.md) follows a subscription from the display back to the source. [MIN-15](MIN-15.md) shows why a receiver must be linked before a synchronous reader starts. [MIN-16](MIN-16.md) uses that same connection mechanism for two different behaviors, `first` and `last`.

In one [MIN-17 benchmark](MIN-17.md#measure-elapsed-time-separately) case, the first pass came at position 100,000. A single receiver took about 1.37 ms, native `first` took 1.62 ms and the workflow with two `mergeMap` stages over notification records took 16.79 ms. The last construction started 100,001 inner subscriptions. These local measurements illustrate Taylor's performance concern. The lifetime counterexample establishes a separate limit on expressive power.

**`flatMap` explains how reactive computations compose. `lift` explains how a destination helps build a receiver. Subscription management determines which work can stop, and when.**
