# RxJS Minimal — Research roadmap

Target: RxJS 7.8.2. Research direction: Hans Schenker. Analysis and documentation: ChatGPT (OpenAI).

## Objective

Find a minimal generating vocabulary for reactive computation, relative to explicitly permitted primitives and observable equivalence. Distinguish compositional minimalism (expressing behavior) from implementation minimalism (constructing operators).

| ID | Chapter | Status |
| --- | --- | --- |
| MIN-01 | [From Meaningful Names to Fundamental Compositions](MIN-01.md) | Initial chapter documented |
| MIN-02 | [The Universal flatMap Hypothesis](MIN-02.md) | Documented; restricted hypothesis refuted |
| MIN-03 | [Cardinality and Value Transformation](MIN-03.md) | Documented |
| MIN-04 | [Concurrency and Flattening Policies](MIN-04.md) | [21 tests](../examples/verify-min-04.mts) pass, including projection order and reentrant inputs |
| MIN-05 | [State and Memory](MIN-05.md) | [10 tests](../examples/verify-min-05.mts) pass, including 511 Boolean sequences, object identity and sharing |
| MIN-06 | [Lifetime and Cancellation](MIN-06.md) | [16 tests](../examples/verify-min-06.mts) pass, including a reentrant counterexample and a second construction |
| MIN-07 | [Time and Scheduling](MIN-07.md) | [22 tests](../examples/verify-min-07.mts) pass, covering scheduled activation, values and terminal notifications |
| MIN-08 | [Source Coordination](MIN-08.md) | [14 tests](../examples/verify-min-08.mts) pass, including two counterexamples for a `combineLatest` construction |
| MIN-09 | [Errors and Completion](MIN-09.md) | [19 tests](../examples/verify-min-09.mts) pass, including resource release, replacement and nested failure |
| MIN-10 | [Distribution and Sharing](MIN-10.md) | [12 tests](../examples/verify-min-10.mts) pass, including replay, reset policies and the placement of `take(1)` |
| MIN-11 | [The Minimal Generating Set](MIN-11.md) | [16 tests](../examples/verify-min-11.mts) pass for a shared measurement, including two constructions and a lifetime counterexample |
| MIN-12 | [Semantic and Performance Verification](MIN-12.md) | [7 tests](../examples/verify-min-12.mts) pass, including 1,093 score sequences and two counterexamples. [Benchmark](../examples/measure-min-12.mts) run separately. |
| MIN-13 | [Paul Taylor — The Universal flatMap Statement](MIN-13.md) | [10 tests](../examples/verify-min-13.mts) pass, covering inner subscriptions and two ways that splitting projection from merging changes the outcome |
| MIN-14 | [Erik Meijer — The lift Abstraction](MIN-14.md) | [8 tests](../examples/verify-min-14.mts) pass, tracing subscription order, delivery and independent map indices |
| MIN-15 | [Value Transformation versus Observer Transformation](MIN-15.md) | [15 tests](../examples/verify-min-15.mts) pass, comparing scheduled and synchronous delivery, early completion and teardown order |
| MIN-16 | [Compositional Minimalism versus Implementation Minimalism](MIN-16.md) | [16 tests](../examples/verify-min-16.mts) pass, comparing first and last matches, shared connection code and the order of predicate evaluation |
| MIN-17 | [Expressive Power versus Execution Efficiency](MIN-17.md) | [13 tests](../examples/verify-min-17.mts) pass, including 1,093 input sequences, two nested counterexamples and measured inner starts. [Benchmark](../examples/measure-min-17.mts) run separately. |
| MIN-18 | [From flatMap to lift — Covariance and Contravariance](MIN-18.md) | [9 runtime tests and 14 strict TypeScript checks](../examples/verify-min-18.mts) pass. Two sorters fit the same operator type and disconnect at different times. |
| MIN-18 companion | [From flatMap to lift in plain JavaScript](MIN-18-JavaScript.md) | [8 checks](../examples/verify-operator-function.mjs) compare the [functional rewrite without `this`](MIN-18.md#a-functional-rewrite-without-this) with RxJS 7.8.2’s `operate()` and exercise its detached `call` method. |
| MIN-19 | [Temporal Parameterization in RxJS](MIN-19.md) | [10 runtime tests and a strict TypeScript check](../examples/verify-min-19.mts) pass. Compare three evaluation times, sharing, retry, cancellation and a count needed before the first input. |

**The original 17 chapters are complete.** MIN-18 explores how an operator connects a receiver. MIN-19 asks when that operator obtains its parameters. The [final assessment of H1, H2 and H3](MIN-17.md#what-did-the-seventeen-chapters-establish) distinguishes the constructions we verified, the restricted hypothesis we refuted and the general question that remains open.

[Final conclusion — Can flatMap implement every RxJS operator?](CONCLUSION.md) evaluates Paul Taylor’s statement and presents our proposed reformulation.

## Hypotheses

- H1: Many named operators are compositions or specializations of more general operations.
- H2: A small generating set can express the target operator behaviors.
- H3: mergeMap can be the sole transformation operator given a specified supporting vocabulary.

The initial H3 vocabulary includes `mergeMap`, `of`, `EMPTY`, `NEVER`, `throwError`, `defer`, `pipe` and pure functions. It excludes custom Observable construction, Subjects, explicit subscriptions and mutable user state. [MIN-02](MIN-02.md) defines Levels A and B and refutes H3 for both with a source that stays open. Level C experiments specify each additional capability and test what it enables.

| Question | Finding |
| --- | --- |
| Can we queue work? | `mergeMap(project, 1)` implements `concatMap(project)`. Varying the limit alone cannot select switching or ignoring. |
| Can we remember earlier inputs? | Two indices can encode a running pass count. Adding `scan` lets a projection use a previous object to build a pair. |
| Can we finish after one value? | `dematerialize` enables early completion. Adding `materialize` also preserves the tested nested completion order when terminal records are admitted immediately. |
| Can we act five milliseconds later? | A scheduled `timer` supplies a future tick. Its placement decides whether to start a subscription, deliver a value or deliver a notification. |
| Can we combine the latest values? | Tagging each input and adding `scan` reproduces the tested pairs. Subscription and teardown order can still differ from `combineLatest`. |
| Can we continue after a terminal event? | A queue can append work after success. With `materialize` and `dematerialize`, completion can close the queue while failure lets a fixed backup start after release. |
| Can a late observer tell what was shared? | A replay connector stores a reading. Reset policies decide whether it survives completion or the departure of the last observer. A pending delivery can also reach a newcomer without replay. |
| Is any generating set minimal? | For one shared measurement, removing any of seven chosen operations loses a required behavior. Allowing `throwError` supplies another way to end the sensor branch. H2 for the full operator set remains open. |
| When can we compare execution cost? | First compare ordered notifications and lifetimes. Two selections agree on ordinary inputs but differ during nested completion. MIN-12 measures the ordinary case at three pass rates. |
| Can we split `mergeMap` into `map` and `mergeAll`? | A concurrency limit can delay projection in `mergeMap`. Projecting before the queue can expose a failure sooner. Even without a limit, nested completion can lose a value in the split version. |
| Which way does a map work? | The destination helps build a receiver for the source. In a chain of two maps the last connects first and projects last. Each has its own index. |
| Does completing the display stop the reader? | With a synchronous source, registering teardown after subscribing can allow two extra reads. Delivering at virtual time zero can hide the difference. |
| Can two different behaviors use the same implementation machinery? | First and last matches can use the same connection and teardown code. Their rules differ on what to remember and when to deliver. Combining stages must preserve when the predicate runs. |
| How much work does one answer require? | For a first pass at position k, the record workflow starts k + 1 inners. Native `first` and the single receiver read the same k scores without per-score inner subscriptions. |

## Verification

The [full suite](../README.md#run-the-examples) passed all 239 tests with RxJS 7.8.2 and Node.js 24.24.0. Some tests assert the exact difference between a candidate and the reference.

Compare values, ordering, virtual time, completion, errors, subscription and teardown traces, reentrancy, state isolation and sharing across subscriptions. Record assumptions and counterexamples. Benchmark performance separately. Passing finite tests does not prove universal equivalence or minimality.

## Historical sources

[Paul Taylor’s presentation](https://www.youtube.com/watch?v=FwsITFVks38&t=84s) discusses flatMap and the cost of extra inners at 01:24–02:27. At [02:43–06:21](https://www.youtube.com/watch?v=FwsITFVks38&t=163s) Taylor credits Erik Meijer with the architectural idea and illustrates lift. Taylor’s [2015 proposal](https://github.com/ReactiveX/rxjs/issues/60) describes an observer factory. [MIN-13](MIN-13.md) separates the historical claim from H3, and [MIN-14](MIN-14.md) follows the actual RxJS 7.8.2 implementation.

Guiding principle: Decomposition reveals the primitives. Composition reveals their expressive power.
