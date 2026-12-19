# MIN-03 — Cardinality and Value Transformation

[Roadmap](ROADMAP.md) · [MIN-02](MIN-02.md) · RxJS 7.8.2

Research direction: Hans Schenker. Analysis and documentation: ChatGPT (OpenAI).

## Intuition

How many output values can one input produce? mergeMap unifies suppression, projection, selection and expansion by projecting each admitted input into an inner source. The inner source describes potential cardinality; execution, cancellation and errors determine actual cardinality.

## Specification

| Strategy | Potential next cardinality per input | Projection |
| --- | --- | --- |
| Suppression | 0 | x => EMPTY |
| Projection | 1 | x => of(f(x)) |
| Selection | 0 or 1 | x => p(x) ? of(x) : EMPTY |
| Duplication | 2 | x => of(x, x) |
| Finite expansion | N | x => of(...expand(x)) |
| Unbounded expansion | potentially infinite | x => interval(1000) |

The first five use Level A from MIN-02 (allow finite variadic of and pure finite expansion). The last requires an additional time-producing source, interval, and is not a Level A/B derivation. NEVER produces zero values and never completes; it is not an infinite sequence of emissions.

For a finite input sequence x_1,...,x_n and successful, uncancelled completion of all inners, total output count is sum(k_i), where k_i is the number of next notifications from inner i. This says nothing about output order or times. With asynchronous inners, default mergeMap allows overlap. A finite input can produce an infinite output, and an infinite input can produce zero output values.

## Worked example

```ts
import { EMPTY, mergeMap, of } from 'rxjs'

const scores$ = of(42, 65, 90)
const projected$ = scores$.pipe(mergeMap(x => of(x * 2)))
const selected$ = scores$.pipe(mergeMap(x => x >= 60 ? of(x) : EMPTY))
const expanded$ = scores$.pipe(mergeMap(x => of(x, x)))
```

Expected next values: projected [84,130,180], selected [65,90], expanded [42,42,65,65,90,90]. All complete synchronously when subscribed, absent errors or cancellation. These descriptions are cold; each subscription executes independently. No implicit sharing or scheduler is introduced.

## Cardinality is not complete behavior

| Inner | Next count | Terminal behavior |
| --- | --- | --- |
| EMPTY | 0 | immediate completion |
| NEVER | 0 | remains open |
| throwError(() => new Error('failure')) | 0 | immediate error |

The last two are Level B. Equal next counts do not imply equal semantics. Likewise take(1) and index-based suppression may emit the same values while differing in upstream lifetime (MIN-02).

## Cardinality and time are independent dimensions

For input A at t=1 and B at t=2, suppose A's inner emits A1 at t=4 and A2 at t=6, while B's emits B1 at t=3 and B2 at t=5. Both inputs have cardinality two. Default mergeMap delivers B1,A1,B2,A2. With concurrency one, B's inner starts only after A's completes, changing the timeline (assuming cold relative-time inners). These are illustrative traces with externally supplied timed inners, not a derivation of time production from Level A.

## Reduction candidates and boundaries

map, filter, mapTo, skip and ignoreElements have straightforward next-level reductions with singleton or empty inners for ordinary values, pure terminating functions and valid indices/counts. This is not a universal equivalence claim for effectful or reentrant contexts. take, distinct, scan and reduce require analysis beyond per-input cardinality, including lifetime, memory or completion awareness. mergeMap supplies its own index; this is not arbitrary user state.

## Verification

Compare next values and counts, order, timestamps, completion/error and subscription teardown. Include empty source, all rejected values, multiple subscriptions, cancellation during expansion, overlapping inners, and an inner that never completes. Existing [behavioral checks](../examples/verify.mts) and [mergeMap challenge](merge-map-challenge.md) are companion material. The new examples and traces are reasoned expectations, not newly executed tests.

## Conclusion

Cardinality describes how much flows; projection describes what flows; timing describes when; flattening policy describes how inner computations coexist; lifetime describes when computation stops. Cardinality is a fundamental dimension, not a complete specification of reactive behavior.

[Next — MIN-04, Concurrency and Flattening Policies](MIN-04.md)
