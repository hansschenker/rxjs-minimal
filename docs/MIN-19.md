# MIN-19 — Temporal Parameterization in RxJS

[RxJS Minimal](../README.md) · [Roadmap](ROADMAP.md) · [MIN-18](MIN-18.md) · [Implementation](../examples/min-19.mts) · [10 executable tests](../examples/verify-min-19.mts) · RxJS 7.8.2

**Research direction** — [Hans Schenker](https://github.com/hansschenker)

**Analysis and verification** — [ChatGPT](https://chatgpt.com/) (OpenAI)

## Intuition — When do we read the dial?

Three apples arrive on the conveyor from [MIN-18](MIN-18.md). Each weighs **150 g**. A dial sets the minimum weight. The rule is simple. Keep an apple if it weighs at least the minimum.

You define the sorter while the dial reads 140 g. Someone turns it to 160 g before the first display subscribes. Then someone changes it twice while the conveyor runs.

| Time | Event | Dial |
| --- | --- | ---: |
| Before subscription | Define the sorter | 140 g |
| 0 ms | Subscribe | 160 g |
| 10 ms | A arrives | 160 g |
| 15 ms | Turn the dial | 140 g |
| 20 ms | B arrives | 140 g |
| 25 ms | Turn the dial | 160 g |
| 30 ms | C arrives | 160 g |
| 35 ms | Conveyor completes | 160 g |

**Can the same comparison accept all three apples, none of them or just B?** Try predicting the display before reading on.

| When the sorter reads the dial | Minimum used for A, B, C | What the display receives |
| --- | --- | --- |
| Once when we define the sorter | 140, 140, 140 g | A at 10 ms, B at 20 ms, C at 30 ms |
| Once when the display subscribes | 160, 160, 160 g | No apples |
| Once for each arriving apple | 160, 140, 160 g | B at 20 ms |

All three displays receive completion at 35 ms. Turning the dial alone emits nothing. An arriving apple triggers the comparison. The cold source supplies the delivery times and each subscription starts its own run.

> **The comparison determines which apples qualify. The evaluation time determines which minimum each apple faces.**

## Specification — What do we supply and when do we evaluate it?

**Operator Behavior = Strategy + Policy + Parameterization**

Here the strategy is filtering. The policy admits an apple when its weight is greater than or equal to the minimum. Parameterization answers two questions.

1. **What do we supply?** A function that can read the minimum weight.
2. **When do we call it?** At definition, on subscription or on each incoming value.

In JavaScript, passing `readMinimumWeight` supplies a function. Passing `readMinimumWeight()` calls it immediately and supplies the result. Passing the function gives the receiver control over when to call it.

| Our teaching name | When the original provider runs | What we reuse |
| --- | --- | --- |
| `atDefinition(read)` | As soon as we call `atDefinition` | One result across all uses of that definition |
| `perSubscription(read)` | Once per subscription to this stage | One result for the lifetime of that subscription |
| `perValue(read)` | On every input to this filter, including rejected apples | The function, with access to the current apple and its index |

These are [our experimental helpers](../examples/min-19.mts). The implementation uses public RxJS 7.8.2 operations. Each line below defines an alternative sorter.

```ts
const fixed = keepAtLeast(atDefinition(readMinimumWeight))
const forThisRun = keepAtLeast(perSubscription(readMinimumWeight))
const forThisApple = keepAtLeast(perValue(readMinimumWeight))
```

The first line reads the dial immediately. All three leave the conveyor idle until subscription. The distinction matters even if nobody ever subscribes.

### A parameter can itself be a function

Suppose the provider selects a predicate. The morning shift uses one rule and the afternoon shift uses another. Each display keeps the rule it received when it connected.

```mermaid
sequenceDiagram
    participant D as Display
    participant F as Filter stage
    participant R as Rule provider
    participant P as Selected rule
    participant S as Conveyor
    D->>F: subscribe()
    F->>R: chooseRule()
    R-->>F: matches
    F->>S: Subscribe to apples
    loop Each arriving apple
        S->>F: next(apple)
        F->>P: matches(apple)
        P-->>F: true or false
        opt Accepted
            F->>D: next(apple)
        end
    end
    S->>F: complete()
    F->>D: complete()
```

The test uses two subscriptions with three 150 g apples each. The first rule sets a 140 g minimum and accepts all three. The second sets a 160 g minimum and rejects all three. We **select a predicate twice** and **apply a predicate six times**.

A saved function can still read a changing variable. To keep a minimum fixed, read the number when choosing the rule and let the predicate close over that number. Saving an object likewise keeps its reference. It does not copy the object.

### Where does the call belong in the MIN-18 workflow?

In the [plain JavaScript demonstration](MIN-18-JavaScript.md), we called the initializer `connect(source, destination)`. [MIN-18 traced how `init()` receives those two arguments](MIN-18.md#how-init-gets-its-source-and-destination). That trace gives us three places to call a parameter provider.

| Moment | In a directly implemented operator | In our experiment |
| --- | --- | --- |
| Definition | In the operator factory | Immediately inside `atDefinition` |
| Subscription | In the operator initializer | Inside the factory passed to [`defer`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/defer.ts#L52-L56) |
| Incoming value | In the receiver’s `next` handler | Inside the [`filter` predicate](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/filter.ts#L61-L75) or `map` projection |

Our `parameterize()` helper uses `defer` to build the inner operator for each subscription. That moves the inner `filter` construction to subscription time. The ordinary `source$.pipe(filter(predicate))` in MIN-18 constructs the filtered Observable during composition. Neither construction needs a scheduler to choose the evaluation time.

### A common shape for value-driven decisions

For an input of type `T` and a parameter of type `P`, we ask for a function that prepares a reader each time this stage is subscribed to.

```ts
type ParameterProvider<T, P> = (value: T, index: number) => P
type Parameterization<T, P> = () => ParameterProvider<T, P>
```

Read the outer function as “prepare for this subscription” and the inner one as “give me the parameter for this input”. A reader that already knows the answer can ignore both arguments.

```ts
function atDefinition<P>(provide: () => P) {
  const parameter = provide()
  return () => () => parameter
}

function perSubscription<P>(provide: () => P) {
  return () => {
    const parameter = provide()
    return () => parameter
  }
}

function perValue<T, P>(provide: ParameterProvider<T, P>) {
  return () => provide
}
```

Observe where `provide()` runs. In the first two cases each input reads a saved answer. In the third case the reader **is** the provider. Any mutable state captured by that function remains shared if we reuse it.

```ts
function parameterize<T, P, R>(
  prepare: Parameterization<T, P>,
  build: (readParameter: ParameterProvider<T, P>) => OperatorFunction<T, R>
): OperatorFunction<T, R> {
  return source => defer(() => {
    const readParameter = prepare()
    const operator = build(readParameter)
    return source.pipe(operator)
  })
}
```

The helper prepares the reader. The operator decides how often to use it. Our sorter calls it once per incoming apple.

```ts
function keepAtLeast(minimum: Parameterization<Apple, number>): MonoTypeOperatorFunction<Apple> {
  return parameterize(minimum, readMinimum =>
    filter((apple, index) => apple.grams >= readMinimum(apple, index))
  )
}
```

We can give the same parameterization to a different operation. Let the minimum grow by 10 g with each incoming apple, starting at 140 g. The input index starts at zero for each subscription.

```ts
const risingMinimum = perValue((_: Apple, index: number) => 140 + 10 * index)
const accepted$ = apples$.pipe(keepAtLeast(risingMinimum))
const margins$ = apples$.pipe(marginAbove(risingMinimum))
```

| Operator | Decision for each 150 g apple | Output |
| --- | --- | --- |
| `keepAtLeast` using `filter` | Does the apple reach 140, 150 or 160 g respectively? | A, B |
| `marginAbove` using `map` | How many grams above or below the minimum? | 10, 0, −10 |

## Verification — Count the calls and watch the display

### Does the provider run when nothing arrives?

Use each definition twice. First try [`EMPTY`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/empty.ts), which completes immediately. Then repeat the experiment with a fresh set of definitions and three apples per subscription. Count calls to the **original provider**.

| Experiment | At definition | Per subscription | Per value |
| --- | ---: | ---: | ---: |
| Define the three parameterizations, no subscription | 1 | 0 | 0 |
| Apply each operator to a source, still no subscription | 1 | 0 | 0 |
| Subscribe twice to each empty workflow | 1 | 2 | 0 |
| In a fresh experiment, subscribe twice to each three-apple workflow | 1 | 2 | 6 |

The empty conveyor isolates the difference between *opening a connection* and *receiving a value*. All six empty subscriptions complete. None needs a comparison.

In the three-apple experiment the first run follows our opening timeline. The second display subscribes at 40 ms with the dial at 140 g. The dial moves to 160 g at 55 ms and back to 140 g at 65 ms.

| Evaluation time | First display, subscribed at 0 ms | Second display, subscribed at 40 ms |
| --- | --- | --- |
| At definition | A, B, C | A, B, C |
| Per subscription | No apples | A, B, C |
| Per value | B at 20 ms | A at 50 ms, C at 70 ms |

Both runs finish 35 ms after their own start. The second display gets a fresh conveyor but reuses the original definition.

### What does “per subscription” count?

Count subscriptions **to the stage that reads the parameter**. In both experiments, `check` stands for `keepAtLeast(perSubscription(readMinimumWeight))`. The number of displays can be misleading in either direction.

**Two displays, one read.** Both displays connect before a live source sends A. The provider always returns 140 g. Both displays receive A in either arrangement.

| Placement | Subscriptions to the filter | Provider calls |
| --- | ---: | ---: |
| `source$.pipe(check, share())` | 1 | 1 |
| `source$.pipe(share(), check)` | 2 | 2 |

**One display, two reads.** A cold source sends A after 1 ms and fails after 3 ms. We retry once. The provider returns 140 g on its first call and 160 g on its second.

| Placement | Provider calls | What the display receives |
| --- | --- | --- |
| `source$.pipe(check, retry(1))` | At 0 and 3 ms | A at 1 ms, error at 6 ms |
| `source$.pipe(retry(1), check)` | At 0 ms only | A at 1 and 4 ms, error at 6 ms |

In both workflows the source opens twice. In the first, the retry also reopens the filter, so the second apple faces the higher minimum. In the second, the same filter stays connected across both attempts.

### What stops the next evaluation?

**Cancellation.** Place `take(1)` after a filter that rejects A and accepts B. The provider runs for both inputs. Delivery of B completes the display and cancels the cold source, so C never triggers a read.

**Failure.** Give all three helpers a provider that throws. In this test A is due at 2 ms.

| Timing | How the failure appears | Source lifetime |
| --- | --- | --- |
| At definition | A JavaScript exception at the call to `atDefinition` | Never opened |
| Per subscription | An `error` notification at subscription | Never opened |
| Per value | An `error` notification when A arrives | Opens at 0 ms, closes at 2 ms |

### Can every operator wait for the first value?

Try a source that never emits or completes. The requirement is to take zero apples.

| Workflow | Source subscriptions | Result |
| --- | ---: | --- |
| `take(0)` | 0 | Completes immediately |
| `takeWhile(() => false)` | 1 | Waits until we cancel |

[`take(0)`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/take.ts#L48-L52) can decide before opening the conveyor. A value-dependent test needs an apple before it can decide. On `NEVER` that moment never comes.

Our [`takeWithCount` experiment](../examples/min-19.mts) accepts the two earlier timings. Its reader has type `() => number`, so it can supply the count before the first input. A strict TypeScript check rejects a reader that requires an apple. A limit that changes as apples arrive would need its own rule for when to complete.

> **The earliest decision an operator must make determines how late we can supply the parameter it needs.**

## Run the checks

After the [one-time installation](../README.md#run-the-examples), run the ten [MIN-19 tests](../examples/verify-min-19.mts) from the repository root.

```bash
node --test examples/verify-min-19.mts
```

Node strips the types. To check that the compiler also rejects the late count, run the following separately. The `@ts-expect-error` check fails if that call ever becomes legal.

```bash
npm install --no-save --no-package-lock rxjs@7.8.2 typescript@5.9.3 @types/node@24.19.5
npx tsc --strict --noEmit --allowImportingTsExtensions --target es2022 --module nodenext examples/verify-min-19.mts
```

## Essential insight

[MIN-18](MIN-18.md#the-lift-workflow-in-sequence-diagrams) separated defining a workflow from activating it. MIN-19 puts that distinction to work. Moving a single call to `provide()` changes which apples arrive, who shares the result and when a failure can be observed.

**Parameterization determines what specializes a computation. Temporal parameterization determines when we obtain that parameter.**
