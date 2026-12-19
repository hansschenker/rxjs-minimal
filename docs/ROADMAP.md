# RxJS Minimal — Research roadmap

Target: RxJS 7.8.2. Research direction: Hans Schenker. Analysis and documentation: ChatGPT (OpenAI).

## Objective

Find a minimal generating vocabulary for reactive computation, relative to explicitly permitted primitives and observable equivalence. Distinguish compositional minimalism (expressing behavior) from implementation minimalism (constructing operators).

| ID | Chapter | Status |
| --- | --- | --- |
| MIN-01 | [From Meaningful Names to Fundamental Compositions](MIN-01.md) | Initial chapter documented |
| MIN-02 | [The Universal flatMap Hypothesis](MIN-02.md) | Documented; restricted hypothesis refuted |
| MIN-03 | [Cardinality and Value Transformation](MIN-03.md) | Documented |
| MIN-04 | Concurrency and Flattening Policies | Planned |
| MIN-05 | State and Memory | Planned |
| MIN-06 | [Lifetime and Cancellation](MIN-06.md) | [14 tests](../examples/verify-min-06.mts) pass, including a reentrant counterexample |
| MIN-07 | Time and Scheduling | Planned |
| MIN-08 | Source Coordination | Planned |
| MIN-09 | Errors and Completion | Planned |
| MIN-10 | Distribution and Sharing | Planned |
| MIN-11 | The Minimal Generating Set | Planned |
| MIN-12 | Semantic and Performance Verification | Planned |
| MIN-13 | Paul Taylor — The Universal flatMap Statement | Source identified |
| MIN-14 | Erik Meijer — The lift Abstraction | Source identified |
| MIN-15 | Value Transformation versus Observer Transformation | Planned |
| MIN-16 | Compositional Minimalism versus Implementation Minimalism | Planned |
| MIN-17 | Expressive Power versus Execution Efficiency | Planned |

## Hypotheses

- H1: Many named operators are compositions or specializations of more general operations.
- H2: A small generating set can express the target operator behaviors.
- H3: mergeMap can be the sole transformation operator given a specified supporting vocabulary.

Initial H3 vocabulary: mergeMap, of, EMPTY, NEVER, throwError, defer, pipe and pure functions. Exclude custom Observable construction, Subjects, explicit subscriptions and mutable user state initially. Record any extension explicitly. H3 is not established; early termination is a known challenge.

## Verification

Compare values, ordering, virtual time, completion, errors, subscription and teardown traces, reentrancy, state isolation and sharing across subscriptions. Record assumptions and counterexamples. Benchmark performance separately. Passing finite tests does not prove universal equivalence or minimality.

## Historical source

[Paul Taylor, RxJS operator presentation](https://www.youtube.com/watch?v=FwsITFVks38): 01:24–02:27 discusses flatMap and allocation overhead; 02:43–06:21 describes lift and credits Erik Meijer with the architectural idea. The historical statement is a research motivation, not a proof about RxJS 7.8.2.

Guiding principle: Decomposition reveals the primitives. Composition reveals their expressive power.
