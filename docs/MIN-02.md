# MIN-02 — The Universal flatMap Hypothesis

[Roadmap](ROADMAP.md) · [MIN-01](MIN-01.md) · RxJS 7.8.2

Research direction: Hans Schenker. Analysis and documentation: ChatGPT (OpenAI).

## Historical motivation

[Paul Taylor's presentation, 02:04–02:27](https://www.youtube.com/watch?v=FwsITFVks38&t=124s) motivates investigating whether all operators can be expressed using flatMap. This is not a formal proof. RxJS 7.8.2 flatMap is an alias for mergeMap.

## Research question

H3: Can every transformation operator in RxJS 7.8.2 be expressed through finite compositions of mergeMap given an explicitly defined supporting vocabulary?

Expressive power asks what can be expressed; universality asks whether the entire target domain can be expressed; minimality asks whether any primitive can be removed. These are distinct questions.

## Experimental levels

| Level | Vocabulary | Scope |
| --- | --- | --- |
| A | mergeMap with default concurrency, of, EMPTY, pure terminating value/index functions, pipe | Value transformation |
| B | A plus NEVER, throwError, defer, configurable concurrency | Extended composition |
| C | B plus individually justified capability extensions | Search for a sufficient generating set |

Use ordinary values and supplied source Observables. A candidate may nest permitted operations but must not hide custom Observable construction, explicit subscriptions, mutable user state, Subjects, or unlisted operators in user functions. defer factories obey the same restrictions. Source access must use the permitted vocabulary; no inspecting or modifying the source internals. The reference and test harness may use the full API.

## Positive examples

map(f) = mergeMap(x => of(f(x))); filter(p) = mergeMap(x => p(x) ? of(x) : EMPTY); concatMap(f) = mergeMap(f, 1) at level B. The first two are candidate behavioral reductions for ordinary pure functions, not claims of full equivalence for every reentrant or effectful context. concatMap is an implementation specialization in 7.8.2.

## Structural obstruction: early normal completion

For a supplied source emitting an unknown ordinary value A at t=2 and remaining open indefinitely, take(1) emits A and completes at t=2. Its upstream subscription ends there.

Any correct candidate must obtain A from the source. A mergeMap with a noncompleted outer source cannot complete normally; if the source is an active inner, its enclosing mergeMap must wait for it. This completion obligation propagates through finite nesting. EMPTY completes an inner, not its enclosing outer. NEVER does not help completion. throwError can terminate abnormally, not normally. defer delays construction without supplying early completion. Concurrency limits queue work, not cancel it.

Under the stated restricted grammar, H3 fails at levels A and B: take(1) is a counterexample. This is a structural argument, not a machine-checked proof or a claim about arbitrary JavaScript. See the existing [mergeMap challenge](merge-map-challenge.md) for the detailed argument and test cases.

## Distinguishing traces

| Event | take(1) | mergeMap((x,i) => i === 0 ? of(x) : EMPTY) |
| --- | --- | --- |
| A at 2 | next(A), complete, detach | next(A), remain subscribed |
| B at 5 | no notification | suppress B |
| Alternatively error at 5 | no notification | error |

The candidate and reference can agree on next values while differing in lifetime and terminal notifications.

## Capability ledger

| Capability | Evidence |
| --- | --- |
| Projection and selection | Candidate reductions at A |
| Queuing | Implementation specialization at B |
| Early normal completion | Missing at A and B under the restrictions |
| State, timing, coordination, sharing | Further investigation required |

A missing capability does not identify a unique necessary operator. Different primitive sets may provide the same capability.

## Verification protocol

Compare value order, virtual timing, completion/error, upstream connection and teardown, repeated subscriptions, sharing and reentrant behavior. Record counterexamples separately from benchmarks. Existing [tests](../examples/verify.mts) and [benchmark](../examples/measure-map.mts) are companion material; no new execution is claimed here.

## Conclusion

The unrestricted historical claim remains a motivation. The restricted universal hypothesis has a counterexample. The research now asks which smallest extensions restore expressive power, without hiding implementation inside user functions.

Next: MIN-03 — Cardinality and Value Transformation.
