# MIN-01 — From Meaningful Names to Fundamental Compositions

[Roadmap](ROADMAP.md) · RxJS 7.8.2

Research direction: Hans Schenker. Analysis and documentation: ChatGPT (OpenAI).

## Intuition

An operator name compresses a reactive intention. Decomposing it reveals the decisions hidden behind that name. Reconstructing it teaches how those decisions compose.

## Specification

A reduction is relative to a chosen vocabulary. Distinguish actual implementation delegation, parameter specialization, and behavioral rewrites under explicit assumptions. A simpler expression is not necessarily a more efficient implementation.

| Named behavior | Candidate expansion | Decision revealed |
| --- | --- | --- |
| skip(n) | filter((_, i) => i >= n) | Position-based admission |
| first(p) | filter(p), take(1), throwIfEmpty() | Selection, early termination, absence |
| concatMap(f) | mergeMap(f, 1) | Queue |
| auditTime(t, s) | audit(() => timer(t, s)) | Input-triggered timing |
| shareReplay(1) | share with ReplaySubject(1) and explicit reset policies | Distribution and lifetime |

Assume a nonnegative integer n, a value-only predicate p, and ordinary RxJS 7.8.2 overloads. The shareReplay expansion requires the exact reset policies documented in the detailed chapter.

## Worked example

For a cold score source emitting 42, 65, 90, first(p) with p = score => score >= 60 selects 65 and completes. For 42, 55 followed by completion, first(p) errors, whereas filter(p), take(1) completes silently. Adding throwIfEmpty restores the missing absence policy.

```ts
const passes = (score: number): boolean => score >= 60

const named$ = scores$.pipe(first(passes))
const expanded$ = scores$.pipe(
  filter(passes),
  take(1),
  throwIfEmpty()
)
```

No work starts until subscription. Each subscription has independent selection state unless the source or workflow is explicitly shared. An upstream error propagates; cancellation before a match prevents subsequent notifications.

## Verification

Test matching input, no match, empty input, upstream error, a nonterminating source, early cancellation and repeated subscriptions. Compare notification and subscription traces, not merely emitted values. Include synchronous and reentrant cases before claiming general equivalence.

The repository already contains [behavioral checks](../examples/verify.mts) and a [timing exercise](../examples/measure-map.mts). No new test execution is claimed by this chapter.

## Teaching method

1. Intuition: express the desired outcome.
2. Specification: identify strategy, policy and parameterization.
3. Decomposition: expose smaller operations.
4. Verification: seek distinguishing traces.
5. Reconstruction: select the meaningful name.

## Detailed operator catalogue

The existing [From Meaningful Name to More Fundamental Composition](from-meaningful-name-to-more-fundamental-composition.md) is the companion analysis for MIN-01, covering eight families with tagged source references. It is retained rather than duplicated or replaced.

## Next chapter

MIN-02 asks whether mergeMap can serve as the sole transformation operator under a restricted vocabulary. See the existing [mergeMap challenge](merge-map-challenge.md) for the initial lifetime counterexample.

**Decomposition reveals the primitives. Composition reveals their expressive power.**
