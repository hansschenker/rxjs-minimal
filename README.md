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

## Research program — MIN-01 to MIN-19

The original 17 chapters are complete. [MIN-18](docs/MIN-18.md) revisits the conclusion from the perspective of the Observer. [MIN-19](docs/MIN-19.md) explores how the moment we read a parameter changes the result. The [research roadmap](docs/ROADMAP.md) sets out the hypotheses, permitted building blocks and verification criteria. [MIN-17](docs/MIN-17.md#what-did-the-seventeen-chapters-establish) summarizes the findings for each hypothesis.

**[Final conclusion — Can flatMap implement every RxJS operator?](docs/CONCLUSION.md)** We evaluate Paul Taylor’s statement, show why a single reading followed by silence tests the limits of `flatMap`, and propose a reformulation.

> **In our attempt to reduce RxJS to its minimum, we considerably expanded our understanding of RxJS.**

**[MIN-18 final conclusion — Why RxJS 5 introduced `lift()`](docs/MIN-18.md#final-conclusion--why-rxjs-5-introduced-lift)** What do `map`, `take` and `mergeMap` share? Follow the RxJS 5 source to see how each operator connects a receiver and decides what to deliver and when to stop.

**[MIN-18 in plain JavaScript — From `flatMap()` to `lift()`](docs/MIN-18-JavaScript.md)** How do you connect a conveyor that sends apples to a display that expects grams? The [functional rewrite without `this`](docs/MIN-18.md#a-functional-rewrite-without-this) gives both ends explicit names. [Run the apple conveyor](examples/lift-in-javascript.mjs) to see why only the first display receives apple B’s weight.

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
| [MIN-10 — Distribution and Sharing](docs/MIN-10.md) | Two displays agree on every reading. What will a third see after the sensor completes? |
| [MIN-11 — The Minimal Generating Set](docs/MIN-11.md) | Can a display join after the sensor disconnects and still get the pair without replay? |
| [MIN-12 — Semantic and Performance Verification](docs/MIN-12.md) | Two selections have the same count, sum and completion time. Is it safe to choose the faster one? |
| [MIN-13 — Paul Taylor — The Universal flatMap Statement](docs/MIN-13.md) | With one request allowed at a time, can invalid request B prevent A from delivering? |
| [MIN-14 — Erik Meijer — The lift Abstraction](docs/MIN-14.md) | Which map connects first? Can two maps give the same score different indices? |
| [MIN-15 — Value Transformation versus Observer Transformation](docs/MIN-15.md) | Both displays receive 65 and completion. Why does one reader also read 90 and 42? |
| [MIN-16 — Compositional Minimalism versus Implementation Minimalism](docs/MIN-16.md) | Why can a second score still cause an error while the first pass is on display? |
| [MIN-17 — Expressive Power versus Execution Efficiency](docs/MIN-17.md) | How can a search pass 1,093 examples and still report an empty result after showing 65? |
| [MIN-18 — From flatMap to lift — Covariance and Contravariance](docs/MIN-18.md) | How can we turn a weight display into an apple receiver without turning grams back into apples? |
| [MIN-19 — Temporal Parameterization in RxJS](docs/MIN-19.md) | How can the same comparison accept three equally heavy apples, none of them or just B? |

## Explore the project

| Read or run | What to investigate |
| --- | --- |
| [From Meaningful Name to More Fundamental Composition](docs/from-meaningful-name-to-more-fundamental-composition.md) | Eight families of examples, from selection and timing to sharing and scheduling. Each expansion links to the RxJS 7.8.2 source. |
| [Can mergeMap be the only operator?](docs/merge-map-challenge.md) | Derive `map`, `filter` and `skip`. Then try to reproduce `take(1)` on a source that stays open. |
| [Behavioral checks](examples/verify.mts) | Compare notifications and subscription lifetimes on a virtual clock. |
| [Timing exercise](examples/measure-map.mts) | Compare the cost of direct mapping with a singleton inner Observable per value. |
| [Selection benchmark](examples/measure-min-12.mts) | Compare two filters with two projections when 0%, 50% or 100% of the scores pass. |
| [First-match benchmark](examples/measure-min-17.mts) | Move one passing score through 100,000 readings. Compare native `first`, a single receiver and two projections over notification records. |

The restricted `mergeMap` vocabulary can select one value and leave the subscription open. MIN-06 adds `dematerialize` to request early completion, then adds `materialize` to let the projection respond to a source that completes during delivery. Changing the concurrency limit in that experiment can even change an error into normal completion.

MIN-07 through MIN-09 ask what can happen **within one instant**. Two workflows can deliver the same values at the same times and still release a resource in a different order. The [backup sensor test](examples/verify-min-09.mts) makes that difference visible. One observer receives a reading and the other gets a busy port error.

MIN-10 through MIN-12 ask **what an observer can tell apart**. A newcomer can reveal whether a completed run was retained. A sensor connection can reveal five milliseconds of unnecessary work. The [removal experiment](docs/MIN-11.md) uses such observations to explain why one shared measurement needs each of seven chosen operations. Change the permitted operations and the answer can change too.

MIN-13 through MIN-15 follow **one subscription in both directions**. Start with [Paul Taylor’s examples](docs/MIN-13.md) of building operators with `flatMap`. Then follow a display back through two maps to the source. The last map connects first and projects last. In the [synchronous reader experiment](examples/verify-min-15.mts), swapping two lines changes how many scores the reader processes even though the display shows exactly the same thing.

MIN-16 and MIN-17 return to **the first passing score**. [Two displays](docs/MIN-16.md) can use the same connection code while one stops at the first pass and the other waits for the last. Then [move the first pass](docs/MIN-17.md) from position 1 to position 100,000. The display still receives 65 and completion. In one construction the number of inner subscriptions rises from 2 to 100,001.

MIN-18 asks **which way the types point**. One function turns a source of apples into a source of weights. The same function turns a receiver of weights into a receiver of apples. In the [two-display experiment](examples/verify-min-18.mts), moving the scale across `share()` leaves both displays unchanged and doubles the number of weighings.

Apply Anders Hejlsberg’s safety test to [one RxJS operator](docs/MIN-18.md#one-operatorfunction-two-directions). Its input is contravariant and its output is covariant. Two apple sorters fit the same `OperatorFunction<Apple, Fruit>` position. Why does one disconnect after the first apple?

MIN-19 asks **when the sorter reads the minimum weight**. Try [`atDefinition`, `perSubscription` and `perValue`](examples/min-19.mts) with the same three apples and two displays. The [ten tests](examples/verify-min-19.mts) show why two displays can share one reading and why one display can trigger two readings.

## Run the examples

Use Node.js 24 and npm from the repository root. The TypeScript files run directly with Node's built-in type stripping.

```bash
npm install --no-save --no-package-lock rxjs@7.8.2
node --test "examples/verify*.mts" "examples/verify*.mjs"
node examples/lift-in-javascript.mjs
node examples/measure-map.mts
node examples/measure-min-12.mts
node examples/measure-min-17.mts
```

The tests use the RxJS [TestScheduler](https://rxjs.dev/guide/testing/marble-testing). Each dash represents one virtual millisecond. Parentheses group events at the same instant.

| Symbol | Meaning |
| --- | --- |
| `a`, `b` | Values |
| <code>&#124;</code> | Normal completion |
| `#` | Error |
| `^` | Subscription begins |
| `!` | Subscription ends |

The benchmarks use elapsed time on your machine. Treat the measurements as local comparisons. Passing the checks establishes the illustrated cases. The project has yet to establish a minimal set for all of RxJS.
