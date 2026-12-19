# RxJS Minimal

**From Meaningful Name to More Fundamental Composition** · RxJS 7.8.2

How much of RxJS can we explain with a small set of operations? Start with a familiar name, uncover the decisions it contains, and test whether a shorter list of building blocks still explains everything we can observe.

**Teaching strategy and project direction** — [Hans Schenker](https://github.com/hansschenker)  
**Analysis, documentation and executable examples** — [ChatGPT](https://chatgpt.com/) (OpenAI)

## Start with a prediction

A stream emits 42, 65 and 90. A passing score is at least 60. Both workflows below return 65.

```ts
const passes = (score: number): boolean => score >= 60

const firstPassing$ = scores$.pipe(first(passes))
const atMostOnePassing$ = scores$.pipe(filter(passes), take(1))
```

Now let the stream complete after 42 and 55. What does each observer receive?

<details>
<summary>Reveal the missing decision</summary>

The first workflow reports an `EmptyError`. The second completes silently. The name `first(passes)` includes a decision about absence.

```ts
scores$.pipe(filter(passes), take(1), throwIfEmpty())
```

Replace `throwIfEmpty()` with `defaultIfEmpty(0)` and the compact name becomes `first(passes, 0)`.

</details>

## Research program — MIN-01 to MIN-17

- [Research roadmap](docs/ROADMAP.md) — hypotheses, historical references and verification criteria.
- [MIN-01 — From Meaningful Names to Fundamental Compositions](docs/MIN-01.md) — first chapter and teaching method.

## Explore the project

| Read or run | What to investigate |
| --- | --- |
| [From Meaningful Name to More Fundamental Composition](docs/from-meaningful-name-to-more-fundamental-composition.md) | Eight families of examples, from selection and timing to sharing and scheduling. Each expansion links to the RxJS 7.8.2 source. |
| [Can mergeMap be the only operator?](docs/merge-map-challenge.md) | Derive `map`, `filter` and `skip`. Then try to reproduce `take(1)` on a source that stays open. |
| [Behavioral checks](examples/verify.mts) | Compare notifications and subscription lifetimes on a virtual clock. |
| [Timing exercise](examples/measure-map.mts) | Compare the cost of direct mapping with a singleton inner Observable per value. |

The search for a minimal set depends on what we allow as a primitive. Here `mergeMap` can select a single value with `of` or skip it with `EMPTY`. Those choices alone cannot force the subscription to finish as soon as the first value arrives. [MIN-06 — Lifetime and Cancellation](docs/MIN-06.md) tests how adding `dematerialize` changes that behavior and shows where the result still differs from `take(1)`.

## Run the examples

Use Node.js 24 and npm from the repository root. The TypeScript files run directly with Node's built-in type stripping.

```bash
npm install --no-save --no-package-lock rxjs@7.8.2
node --test examples/verify.mts examples/verify-min-06.mts
node examples/measure-map.mts
```

The tests use the RxJS [TestScheduler](https://rxjs.dev/guide/testing/marble-testing). Each dash represents one virtual millisecond. Parentheses group events at the same instant.

| Symbol | Meaning |
| --- | --- |
| `a`, `b` | Values |
| <code>&#124;</code> | Normal completion |
| `#` | Error |
| `^` | Subscription begins |
| `!` | Subscription ends |

The timing exercise uses elapsed time on your machine. Treat the measurements as a local comparison. Passing the checks establishes the illustrated cases. The project has yet to establish a minimal set for all of RxJS.
