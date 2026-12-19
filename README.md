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

The [research roadmap](docs/ROADMAP.md) sets out the hypotheses, permitted building blocks and verification criteria.

| Chapter | Question to try |
| --- | --- |
| [MIN-01 — From Meaningful Names to Fundamental Compositions](docs/MIN-01.md) | Which decision is hidden inside a familiar name? |
| [MIN-02 — The Universal flatMap Hypothesis](docs/MIN-02.md) | What may we use alongside `mergeMap`? |
| [MIN-03 — Cardinality and Value Transformation](docs/MIN-03.md) | How many outputs can one input produce? |
| [MIN-04 — Concurrency and Flattening Policies](docs/MIN-04.md) | What happens to A and B if B arrives while A is active? |
| [MIN-05 — State and Memory](docs/MIN-05.md) | Can two indices count passes? Can they recover the previous object? |
| [MIN-06 — Lifetime and Cancellation](docs/MIN-06.md) | What if the source completes while the observer is receiving A? |
| [MIN-07 — Time and Scheduling](docs/MIN-07.md) | If A and B arrive at the same times in three workflows, what did each one delay? |
| [MIN-08 — Source Coordination](docs/MIN-08.md) | Two orders arrive before the first exchange rate. Which order gets priced when the rate arrives? |
| [MIN-09 — Errors and Completion](docs/MIN-09.md) | Can the backup sensor open the port before the failed sensor releases it? |

## Explore the project

| Read or run | What to investigate |
| --- | --- |
| [From Meaningful Name to More Fundamental Composition](docs/from-meaningful-name-to-more-fundamental-composition.md) | Eight families of examples, from selection and timing to sharing and scheduling. Each expansion links to the RxJS 7.8.2 source. |
| [Can mergeMap be the only operator?](docs/merge-map-challenge.md) | Derive `map`, `filter` and `skip`. Then try to reproduce `take(1)` on a source that stays open. |
| [Behavioral checks](examples/verify.mts) | Compare notifications and subscription lifetimes on a virtual clock. |
| [Timing exercise](examples/measure-map.mts) | Compare the cost of direct mapping with a singleton inner Observable per value. |

The restricted `mergeMap` vocabulary can select one value and leave the subscription open. MIN-06 adds `dematerialize` to request early completion, then adds `materialize` to let the projection respond to a source that completes during delivery. Changing the concurrency limit in that experiment can even change an error into normal completion.

MIN-07 through MIN-09 ask what can happen **within one instant**. Two workflows can deliver the same values at the same times and still release a resource in a different order. The [backup sensor test](examples/verify-min-09.mts) makes that difference visible. One observer receives a reading and the other gets a busy port error.

## Run the examples

Use Node.js 24 and npm from the repository root. The TypeScript files run directly with Node's built-in type stripping.

```bash
npm install --no-save --no-package-lock rxjs@7.8.2
node --test "examples/verify*.mts"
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
