# MIN-12 — Semantic and Performance Verification

[Roadmap](ROADMAP.md) · [MIN-11](MIN-11.md) · [7 executable tests](../examples/verify-min-12.mts) · [Benchmark](../examples/measure-min-12.mts) · RxJS 7.8.2

**Research direction** — Hans Schenker

**Analysis and verification** — ChatGPT (OpenAI)

## Intuition

Display every other passing score, starting with the first. A score of 60 passes. The source sends 42, 65, 90, 90 and 65, then completes. Two workflows each deliver two scores, add up to 155 and complete at 11 ms.

Would you accept the faster one?

## Specification — Which position counts?

Every score has a position among **all scores**. Only a passing score gets a position among **passes**. Keep passes at positions 0, 2, 4 and so on. Forward each selected score immediately. Forward source completion or error, and disconnect silently if the observer cancels. Each subscription starts counting at zero unless we explicitly share the selection.

| Time in ms | Score | Source index | Pass index | Keep even pass indices | Keep passing scores at even source indices |
| --- | --- | --- | --- | --- | --- |
| 1 | 42 | 0 | — | — | — |
| 3 | 65 | 1 | 0 | **65** | — |
| 5 | 90 | 2 | 1 | — | **90** |
| 7 | 90 | 3 | 2 | **90** | — |
| 9 | 65 | 4 | 3 | — | **65** |

Both observers see the same two numbers. They receive them in opposite orders and at different times. Even checking the source subscription from 0 to 11 ms would miss this mistake.

The reference uses two [`filter` stages](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/filter.ts). The [Level A](MIN-02.md) candidate uses two `mergeMap` stages with synchronous inners.

```ts
const passes = (score: number): boolean => score >= 60
const keepPosition = (_score: number, index: number): boolean => index % 2 === 0

scores$.pipe(filter(passes), filter(keepPosition))

scores$.pipe(
  mergeMap(score => passes(score) ? of(score) : EMPTY),
  mergeMap((score, index) => keepPosition(score, index) ? of(score) : EMPTY)
)
```

One projection using `score >= 60 && index % 2 === 0` implements the last column. Keeping both stages lets the second index count exactly the values admitted by the first. This is the same use of position as memory that we explored in [MIN-05](MIN-05.md).

## Verification — What could disprove the rewrite?

The [tests](../examples/verify-min-12.mts) and the [benchmark](../examples/measure-min-12.mts) import the [same two workflows](../examples/min-12.mts). Only the tests include the deliberately incorrect one-index version.

| Experiment | What the tests check |
| --- | --- |
| Five scores above | Exact values and virtual times, completion, subscription span and the misleading agreement on count and sum |
| All 1,093 sequences of length 0 through 6 over 59, 60 and 90 | An independent rule flips a keep/skip flag on each pass. Both workflows match it on two subscriptions per description. |
| Error after a skipped pass | Both forward the error and release the source at 5 ms. |
| Cancellation | Leaving at 4 ms drops the score due at 5. Downstream `take(1)` can also stop a synchronous source on the first pass. |
| Observer joins after the first pass | Sharing just the input gives the newcomer a fresh index. Sharing the selection makes the newcomer wait for the third pass overall. |

### A difference even with two indices

A live source sends 65. While receiving it, the observer calls `scores.complete()` and records when that call returns. All of this happens in one turn.

| Workflow | First | Second | Third |
| --- | --- | --- | --- |
| Two filters | Receive 65 | Receive completion | The call returns |
| Two projections | Receive 65 | The call returns | Receive completion |

The [merge completion rule](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeInternals.ts) waits for active inners. Here the inners are still delivering 65 during the nested call. This repeats the [MIN-06](MIN-06.md) ordering problem in an ordinary selection workflow. The test passes by asserting the difference. **If this order matters, reject the rewrite here.**

## Performance — How much work happens when nothing gets through?

For a narrower workload, use a synchronous, on-demand array source with no feedback from the observer. Neither workflow introduces a scheduler or shares the execution. Each timed subscription consumes 100,000 scores. The first stage admits 0%, 50% or 100% of them. The second stage keeps half the passes.

Run the checks first, then time the two workflows separately from the test suite. Use Node.js 24 after the [one-time installation](../README.md#run-the-examples).

```bash
node --test examples/verify-min-12.mts
node examples/measure-min-12.mts
```

For each input pattern, the benchmark checks the entire output in order against an expected repeating block. It then warms up both workflows six times and times 16 pairs, alternating which runs first. Every run checks count, sum and completion after timing. The timer covers subscription through synchronous return, including delivery and teardown. Input generation, workflow construction and assertions are outside that interval.

One run with RxJS 7.8.2, Node.js 24.24.0 and V8 13.6.233.17-node.66 on Linux x64 gave these medians per subscription.

| Pass rate | Outputs | Inner subscriptions in the reduction | Two filters | Two projections |
| --- | --- | --- | --- | --- |
| 0% | 0 | 100,000 | 1.200 ms | 14.971 ms |
| 50% | 25,000 | 150,000 | 2.342 ms | 28.422 ms |
| 100% | 50,000 | 200,000 | 3.402 ms | 39.676 ms |

The inner counts follow from the construction. The first stage subscribes once per score and the second once per pass. RxJS reuses the `EMPTY` Observable, yet each rejection creates a fresh subscription to it. **Zero output can still require 100,000 inner subscriptions.**

Virtual time tells us when a score reaches an observer. Elapsed time tells us how long a machine took to execute a workload. The table measures the latter. It neither isolates allocation costs nor predicts a fixed speed ratio. Use the two filters to express the rule directly. The reduction explains why both positions matter and what work the more general composition introduces.

[Next on the roadmap — MIN-13, Paul Taylor and the Universal flatMap Statement](ROADMAP.md)
