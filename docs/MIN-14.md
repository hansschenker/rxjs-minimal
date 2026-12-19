# MIN-14 — Erik Meijer — The lift Abstraction

[Roadmap](ROADMAP.md) · [MIN-13](MIN-13.md) · [8 executable tests](../examples/verify-min-14.mts) · RxJS 7.8.2

**Research direction** — Hans Schenker

**Analysis and verification** — ChatGPT (OpenAI)

## Intuition

A display accepts text. A score source sends numbers. One map decides whether a score passes. Another turns that decision into a label. **Which map has to be ready first if the source can send 65 as soon as we connect?**

```ts
const passes = (score: number): boolean => score >= 60
const label = (passed: boolean): string => passed ? 'pass' : 'retry'

const labels$ = scores$.pipe(map(passes), map(label))
```

Start at the display. Given a way to show text, we can accept a Boolean by turning it into text. Given that way to accept a Boolean, we can accept a number by testing the score. Now the source has a receiver for its first number.

| Phase | First | Second | Third |
| --- | --- | --- | --- |
| Compose the description | Start with scores | Apply `map(passes)` | Apply `map(label)` |
| Subscribe the display | Connect `label` | Connect `passes` | Open the score source |
| Deliver 65 | `passes(65)` gives `true` | `label(true)` gives `'pass'` | Show `'pass'` |
| Deliver 42 | `passes(42)` gives `false` | `label(false)` gives `'retry'` | Show `'retry'` |

**The last map connects first and projects last.** Both maps connect even when the source completes without a single score. Neither map introduces a scheduler or shares an execution.

## Specification — What turns around?

In [Paul Taylor's presentation at 02:43](https://www.youtube.com/watch?v=FwsITFVks38&t=163s), Taylor credits Erik Meijer with suggesting the move to `lift`. Taylor's [2015 proposal](https://github.com/ReactiveX/rxjs/issues/60) illustrates the idea with an observer factory. His [explanation at 02:58](https://www.youtube.com/watch?v=FwsITFVks38&t=178s) makes the change of direction explicit.

| View of one map | Type direction | For `map(passes)` |
| --- | --- | --- |
| Project a value, ignoring the index | `A → B` | Number to Boolean |
| Transform a description | `Observable<A> → Observable<B>` | Scores to decisions |
| Prepare a receiver | `Observer<B> → Observer<A>` | Given a receiver for decisions, build one for scores |

The last row describes the idea behind the implementation. It requires no inverse for `passes`. We never try to recover a score from `true`. We use the original function when a score arrives.

### Follow the actual RxJS 7.8.2 calls

1. [`map`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/map.ts#L47-L61) uses [`operate`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/util/lift.ts#L17-L32) to build an operator. Applying it to a plain Observable calls [`source.lift`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/Observable.ts#L52-L65). The new Observable remembers its source and operator. The score source is still disconnected.
2. On [subscription](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/Observable.ts#L205-L229), RxJS invokes `operator.call(subscriber, source)`. For the function installed by `operate`, the downstream subscriber becomes `this`. The initializer receives both the source and that destination.
3. Each map starts an index at zero, creates an [operator subscriber](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/OperatorSubscriber.ts#L66-L77) and subscribes it to the preceding source. The [subscriber constructor](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/Subscriber.ts#L47-L55) adds it to the downstream subscription. Closing the display can therefore close the chain.
4. A score triggers projection and immediate delivery to the next subscriber. Source completion and error pass through. A thrown projection becomes an error for the destination.

[`mergeMap`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeMap.ts#L93) also uses `operate`. Its initializer delegates to [`mergeInternals`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeInternals.ts#L26-L71) to manage the queue and active inners. Both operators use the same way to connect. They make different decisions when a value arrives.

The method `lift` returns an Observable. The work of preparing an input subscriber happens later, inside the map initializer. The [test probe](../examples/verify-min-14.mts) wraps each real map initializer to log when RxJS calls it. It uses deprecated internals solely to inspect this version. Application code can use `pipe` and `map` directly.

## Verification — Can two maps use one index?

Each map counts the values **entering that map**. Put `share()` between two indexed maps. One display connects at 0 ms and another at 2 ms. The source sends 65 at 1 ms and 42 at 3 ms, then completes at 5 ms. The late display sees the second decision from the shared map, but the first label in its own map. Its pair of indices is `1/0`.

Can the indices differ even with **one** display, no `share()` and no filtering?

In the last test, a live `Subject` sends 65. While the first projection is handling 65, it asks the same source to send 90 synchronously. RxJS has already advanced the first index before calling the projection. The second map is still waiting for its first input.

| Score in delivery order | Index entering the first map | Index entering the second map | Pair if a single map reuses its index |
| --- | --- | --- | --- |
| 90 | 1 | 0 | `1/1` |
| 65 | 0 | 1 | `0/0` |

The nested 90 reaches the display first. Two maps record `90 1/0` and `65 0/1`. Combining them into `map((score, i) => display(assess(score, i), i))` changes both labels. Sending 90 only after delivery of 65 returns makes the two versions agree again.

This counterexample needs feedback and index-sensitive projections. Ordinary pure unary functions still compose in the familiar order `g(f(value))`. **A map's index belongs to its subscription.** A score carries no universal position through a workflow.

The [tests](../examples/verify-min-14.mts) also check repeat subscriptions, empty completion, a source error at 5 ms, a throw in either projection at 3 ms and silent cancellation at 2 ms. Each virtual-time check verifies the source connection as well as the display.

Run `node --test examples/verify-min-14.mts` after the [one-time installation](../README.md#run-the-examples).

[Next — MIN-15, Value Transformation versus Observer Transformation](MIN-15.md)
