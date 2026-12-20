# MIN-18 — From flatMap to lift — Covariance and Contravariance

[Start with plain JavaScript](MIN-18-JavaScript.md) · [RxJS Minimal](../README.md) · [MIN-17](MIN-17.md) · [Conclusion of MIN-01 through MIN-17](CONCLUSION.md) · [9 runtime tests and 14 type checks](../examples/verify-min-18.mts) · RxJS 7.8.2

**Research direction** — [Hans Schenker](https://github.com/hansschenker)

**Analysis and verification** — [ChatGPT](https://chatgpt.com/) (OpenAI)

## Intuition — Which way does the scale work?

An apple conveyor delivers two different apples, A and B. Each weighs 150 grams. The display accepts numbers. We have one function, `weigh: Apple → number`.

We can put the scale on the conveyor and produce a stream of weights. We can also fit the scale to the display and give the conveyor a receiver that accepts apples.

**How can the second construction go backwards if we cannot recover an apple from 150 grams?**

| Given one function `f: A → B` | What we start with | What we obtain |
| --- | --- | --- |
| Map the source | `Observable<A>` | `Observable<B>` |
| Adapt the destination | `Observer<B>` | `Observer<A>` |

The second row reverses the order of the **receiver types**. When an apple arrives, both constructions still call `weigh(apple)`. **We reverse the construction of the receiver while using the original function in its original direction.**

> **From `flatMap` to `lift`, the perspective shifts from covariant Observable composition to contravariant Observer adaptation.**

This is our reading of the design. Calling `flatMap` covariant and `lift` contravariant would be misleading. Both directions coexist inside a single `map`. In RxJS 7.8.2, even `flatMap` uses the machinery of `lift`.

## Why Taylor moved the discussion from flatMap to lift

In [his RxJS 5 presentation](https://www.youtube.com/watch?v=FwsITFVks38&t=101s), Paul Taylor shows how a projection can return one value in an Observable for a map, or choose between one value and none for a filter. At [02:43](https://www.youtube.com/watch?v=FwsITFVks38&t=163s) he credits Erik Meijer with suggesting a different way to implement operators.

| Question | What the operator author receives | What the author decides |
| --- | --- | --- |
| What should each apple contribute? | A value and its index in a `flatMap` projection | Which inner Observable to return. The merge policy allows overlap by default. |
| How can this display receive apples? | At subscription, a destination Subscriber and the source | How to connect, handle `next`, `error` and `complete`, and link the lifetimes. |

In Taylor’s simplified notation the `flatMap` projection has type `A → Observable<B>`. RxJS also accepts other `ObservableInput` values. Its projection sees each admitted input. The surrounding merge decides what to do when a source or inner completes.

Compare `map(weigh)` with `mergeMap(apple => of(weigh(apple)))`. For two apples the latter starts two singleton inner subscriptions. A direct map calls the projection twice without those inner subscriptions. [MIN-13](MIN-13.md) counts the work. [MIN-17](MIN-17.md) separates counting from measuring elapsed time.

[Taylor’s 2015 proposal](https://github.com/ReactiveX/rxjs/issues/60) also aimed to shorten the subscription call stack, reduce temporary closures and let a custom Observable type preserve its methods through composition. [Ben Lesh suggested a debugger](https://github.com/ReactiveX/rxjs/issues/60#issuecomment-120476702) that could wrap the receivers of lifted operators. A construction trace can reveal which stages exist. To see which actually run, a debugger also has to follow subscriptions, notifications and teardown.

### What exactly is reversed?

[Taylor’s later explanation](https://github.com/ReactiveX/rxjs/issues/2911#issuecomment-344475707) distinguishes the simple receiver factory from the implementation that also controls source subscription.

| Phase | What happens in a chain of ordinary maps |
| --- | --- |
| Description and composition | Starting at the source, each map builds a new Observable description. |
| Activation | Starting at the destination, each map prepares the receiver needed by the preceding stage. The last map connects first. |
| Execution | Values move from source to destination. The first map projects first. |
| Termination | Source errors and completion travel downstream. Closing a destination releases its linked upstream subscriptions. Explicit cancellation sends no completion notification. |

In 7.8.2, [`flatMap`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/flatMap.ts) aliases [`mergeMap`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeMap.ts#L81-L94). Both `mergeMap` and [`map`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/map.ts#L47-L61) use [`operate`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/util/lift.ts#L17-L32), which calls [`source.lift`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/Observable.ts#L52-L65). On a plain Observable, `lift` stores the source and operator on a new Observable. Later [`subscribe`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/Observable.ts#L205-L229) invokes the operator with the destination and source.

A [Subscriber](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/Subscriber.ts#L10-L55) is both an Observer and a Subscription. It can receive a value and own the connection that delivered it. **`Observer<B> → Observer<A>` describes the adapter.** Applying `lift` with that operator to an `Observable<A>` returns an `Observable<B>`. RxJS 7.8.2 marks direct use of `lift` as deprecated. [MIN-14](MIN-14.md) traces the internal calls.

## Specification — Who can replace whom?

### Anders Hejlsberg’s safety test

In [*Co- and Contra-variance in C# 4.0* at Lang.NET 2009](https://www.youtube.com/watch?v=BTtDumVevTQ&t=66s), Anders Hejlsberg hands a `string[]` to a method that accepts an `object[]`. The method stores a string successfully. Then it tries to store a button. The compiler allowed the conversion, but the runtime must reject the write. **Which operation made the substitution unsafe?**

The dangerous operation was writing. Give the method a read-only interface and it can safely read every string as an object. Hejlsberg then turns the question around for a consumer.

| Example from the talk | What the interface lets us do | Safe substitution |
| --- | --- | --- |
| [03:33 · `IEnumerable<out T>`](https://www.youtube.com/watch?v=BTtDumVevTQ&t=213s) | Read values of type `T`. | A sequence of strings can supply a reader expecting objects. |
| [06:45 · `IComparer<in T>`](https://www.youtube.com/watch?v=BTtDumVevTQ&t=405s) | Supply two values of type `T` for comparison. | A comparer that handles any two objects can compare two strings. |

The comparer returns an integer. Why is it still contravariant? **Follow the particular type parameter.** Both arguments carry `T`. The result carries no `T`. C# makes that promise explicit with [`in` and `out` on generic interfaces and delegates](https://learn.microsoft.com/en-us/dotnet/standard/generics/covariance-and-contravariance). At [06:05](https://www.youtube.com/watch?v=BTtDumVevTQ&t=365s), Hejlsberg explains why documenting the promise up front matters. Adding a new operation later could invalidate substitutions that callers already depend on.

### Apply the test to the conveyor

Every apple is a fruit. A pear is a fruit too. Imagine replacing either end of our conveyor.

| Role | Safe substitution | Why |
| --- | --- | --- |
| **Covariant** producer | Use `Observable<Apple>` where `Observable<Fruit>` is expected. | A buyer accepting fruit can receive every apple. |
| **Contravariant** consumer | Use `Observer<Fruit>` where `Observer<Apple>` is expected. | A worker handling any fruit can handle every apple. |
| **Invariant** reader and writer | Keep `Subject<Apple>` and `Subject<Fruit>` distinct. | Widening lets someone send a pear to apple readers. Narrowing promises apples to a reader who might receive a pear. |

The pear plays the role of Hejlsberg’s button. If a display only needs deliveries, give it [`appleSubject.asObservable()`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/Subject.ts#L146-L156). That view can supply a reader of fruit. The display has no `next` method on that view to inject a pear. The same live Subject still supplies the values.

The substitution example uses a subtype relationship. The scale example uses an arbitrary function. For `Apple → Fruit`, we simply view an apple as a fruit. For `Apple → number`, we actually weigh it. Both examples show which direction the producer and receiver types take.

### Why consuming a consumer gives a producer

Keep just the part of the subscription contract that carries the value type.

```ts
type Receive<T> = (value: T) => void
type Connect<T> = (receive: Receive<T>) => Subscription
```

A receiver takes `T` as input. A connection takes that receiver as input. Each input position reverses the direction of safe substitution. The two reversals cancel. A connection that supplies apples can safely accept any receiver prepared for fruit.

Erik Meijer calls duality [“buy one, get one free”](https://csl.stanford.edu/~christos/pldi2010.fit/meijer.duality.pdf). In *Subject/Observer is Dual to Iterator*, he derives a push protocol from a pull protocol and writes the .NET interfaces as `IObservable<out T>` and `IObserver<in T>`. Our RxJS example applies that way of looking for a complementary perspective.

- **Duality** asks what happens when we reverse a protocol, as in pulling and pushing values.
- **Inversion of control** asks who invokes whom. After we supply an operator, RxJS invokes its subscription logic when a consumer connects.
- **Variance** asks which substitutions preserve the contract. It says nothing about when an apple arrives.

## One OperatorFunction, two directions

Our conveyor needs a station that accepts apples and promises fruit at its output. The available sorter accepts **any fruit** and forwards **only apples**. Can we install it?

Yes. The sorter can handle every apple the conveyor supplies. The buyer can accept every apple the sorter delivers.

> **One RxJS `OperatorFunction<A, B>` combines both directions. It is contravariant in its input `A` and covariant in its output `B`.**

Expand the [RxJS 7.8.2 declaration](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/types.ts#L19-L40) into its function signature.

```ts
type OperatorFunction<A, B> = (source: Observable<A>) => Observable<B>
```

Both Observables are covariant in the values they supply. The function takes the first Observable as an argument, which reverses the direction for `A`. It returns the second, preserving the direction for `B`.

| Hold one end fixed | Safe change in a replacement | What could go wrong in reverse? |
| --- | --- | --- |
| Same output | Accept fruit wherever apples were required. | An apple-only station could receive a pear. |
| Same input | Promise apples wherever fruit was sufficient. | A buyer expecting apples could receive a pear. |

The [type guard overload of `filter`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/filter.ts#L5-L11) lets us demonstrate both changes in one assignment.

```ts
const isApple = (fruit: Fruit): fruit is Apple => fruit.kind === 'apple'
const sortApples: OperatorFunction<Fruit, Apple> = filter(isApple)
const station: OperatorFunction<Apple, Fruit> = sortApples
```

What if we give both positions the **same** type parameter? RxJS defines `MonoTypeOperatorFunction<T>` as `OperatorFunction<T, T>`. With `T` fixed, neither the apple version nor the fruit version can safely replace the other. One direction fails at the input and the other at the output. This is invariance again.

### Two compatible sorters, two different lifetimes

The [first test](../examples/verify-min-18.mts) sends a pear and two apples through the sorter. The pear drops out. Both apples keep their original arrival times. Now add a second candidate.

```ts
const firstApple: OperatorFunction<Fruit, Apple> = source$ =>
  source$.pipe(sortApples, take(1))
```

Both candidates fit the same `OperatorFunction<Apple, Fruit>` position. Connect each to its own cold run at 0 ms. A arrives at 1 ms, B at 3 ms and the source is due to complete at 5 ms. Neither operator introduces scheduling or sharing.

| Candidate | 1 ms | 3 ms | 5 ms | Source connection ends |
| --- | --- | --- | --- | --- |
| `sortApples` | A | B | Complete | 5 ms |
| `firstApple` | A and completion | Disconnected | Disconnected | 1 ms |

### Three complementary views

| Perspective | Question to ask about the conveyor |
| --- | --- |
| Erik Meijer · Duality | What changes if the buyer pulls each apple instead of the conveyor pushing it? |
| Anders Hejlsberg · Type safety | Can the sorter handle every possible input and keep its promise to the buyer? |
| Paul Taylor · Operator implementation | How does the receiver built for `take(1)` close the connection before B arrives? |

**Variance tells us which types fit. A behavioral test tells us whether the replacement keeps the workflow’s promise.**

## Verification — Move the scale

The [experiment](../examples/verify-min-18.mts) supplies this small teaching adapter. We assume a pure, non-throwing, unary projection and an ordinary display. The name `contramap` is local to the example.

```ts
const contramap = <A, B>(project: (value: A) => B) =>
  (destination: Observer<B>): Observer<A> => ({
    next: value => destination.next(project(value)),
    error: (error: unknown) => destination.error(error),
    complete: () => destination.complete()
  })

// Two independent runs with fresh displays
const left = apples$.pipe(map(weigh)).subscribe(leftDisplay)
const right = apples$.subscribe(contramap(weigh)(rightDisplay))
```

Each subscription starts a fresh run of the cold source. Apples arrive at 1 and 3 ms. Both displays show 150 twice and complete at 5 ms. Neither construction introduces a scheduler. The tests also compare empty completion, a source failure and cancellation at 2 ms. In the cancellation case both displays see just one 150 and both connections end silently at 2 ms.

The adapter forwards source errors. A projection that throws inside a plain observer's `next` would be a consumer error. Native `map` routes projection failures into the stream's error channel. The adapter also leaves cancellation to whoever holds the returned subscription. [MIN-15](MIN-15.md) shows why attaching a teardown after a synchronous source has started can be too late.

### What happens when two displays share one conveyor?

Both displays connect before the first apple. Predict the number of calls to `weigh`.

| What the displays share | Conveyor connections | What each display shows | Apples weighed, in order |
| --- | ---: | --- | --- |
| Weights with `map(weigh), share()` | 1 | 150, 150 | A, B |
| Apples with `share()` and one adapted receiver per display | 1 | 150, 150 | A, A, B, B |

**One shared conveyor can still have two scales.** Moving the projection across the sharing boundary preserves the displayed values here and doubles the number of calls to `weigh`. What we get for free is a second use of the same rule. Where we apply it determines how many times it runs.

### Does selecting one apple stop the conveyor?

Change the requirement. We want the first apple, then immediate completion. A arrives at 10 ms, B at 20 ms and the source is due to fail at 30 ms. Each workflow has its own cold subscription.

| Workflow | At 10 ms | At 30 ms | Source connection ends |
| --- | --- | --- | --- |
| `mergeMap((apple, i) => i === 0 ? of(apple) : EMPTY)` | A | Error | 30 ms |
| `take(1)` | A and completion | Already disconnected | 10 ms |

Completing the singleton inner leaves the outer subscription open. [`take(1)`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/take.ts#L48-L70) requests completion on the destination after delivering A. That closes the linked subscription before B arrives. [MIN-06](MIN-06.md) and the [original conclusion](CONCLUSION.md) explain the limits of the restricted vocabulary. On a shared conveyor, one display can detach while another keeps the conveyor running.

**Variance explains which receiver fits. The operator decides what to deliver. Subscription ownership determines which work can stop.**

### How `init()` gets its source and destination

**`init()` is where the Observable and Subscriber meet.** It is the operator-specific function passed to `operate()`. Its job is to establish the connection and decide how to handle notifications for this subscription.

#### 1. Where do the two arguments come from?

Consider the middle operator in this workflow. Which source and which destination does `filter` see?

```ts
const result$ = source$.pipe(
  map(double),
  filter(isPositive),
  take(3)
)

result$.subscribe(display)
```

| Argument to `filter`’s initializer | Where it comes from | When it becomes available |
| --- | --- | --- |
| `source` | The Observable returned by applying `map(double)` | During composition, when we apply `filter(isPositive)` to that Observable. |
| `destination` | The Subscriber that `take(3)` prepares to receive passing values | During activation, when `take` subscribes to the filtered Observable. |

**The source comes from the left during composition. The destination comes from the right during subscription.** Both are local to the operator. The original `source$` is one stage farther upstream, and the final display is one stage farther downstream.

#### 2. How does RxJS bring them together?

In RxJS 7.8.2, [`operate(init)`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/util/lift.ts#L17-L32) returns a function that remembers `init` through a closure. Applying that function calls [`lift()`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/Observable.ts#L60-L65). The resulting Observable stores its upstream `source` and a wrapper function in its `operator` field. Here is the essential part, with type checks and error handling omitted.

```js
function operate(init) {
  return source => source.lift(function (liftedSource) {
    return init(liftedSource, this)
  })
}
```

When `take` subscribes to the filtered Observable, [`subscribe()`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/Observable.ts#L209-L217) retrieves the stored operator and source and makes the decisive call.

```ts
operator.call(subscriber, source)
```

In the original RxJS implementation, `operator` is a function. JavaScript’s `Function.prototype.call` uses its first argument as `this` inside that function. Its second argument becomes the wrapper’s first parameter, `liftedSource`. That is why the wrapper uses a regular function. An arrow function would capture `this` from its surroundings.

| Inside the wrapper | For this particular `filter` |
| --- | --- |
| `liftedSource` | The mapped Observable |
| `this` | The Subscriber created by `take(3)` |
| `init(liftedSource, this)` | `init(mapped$, takeSubscriber)` |

#### 3. What does `init()` do with them?

Here is [the initializer in `filter`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/filter.ts#L61-L75) written with descriptive names and the optional predicate context omitted.

```js
const init = (source, destination) => {
  let index = 0
  const filterSubscriber = createOperatorSubscriber(destination, value => {
    if (isPositive(value, index++)) destination.next(value)
  })
  source.subscribe(filterSubscriber)
}
```

The initializer runs once each time this stage is subscribed to. The predicate runs once per incoming value. Each subscription gets its own index and receiver. The [Subscriber constructor](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/Subscriber.ts#L47-L55) links the receiver to its destination **before** the source can deliver its first value.

With a cold source that sends `-1, 2, 3, 4, 5` synchronously, the display receives `4, 6, 8` and completion. After the third positive value, `take(3)` closes the connection through `filter` and `map`. A source that checks whether its Subscriber is closed can stop before reading `5`. No scheduler or sharing is involved.

<a name="user-friendly-names-for-operate-lift-and-init"></a>

#### 4. Our user-friendly names make this much clearer

Return to the apple conveyor and follow [`take(1)`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/take.ts#L48-L70). The middle column gives our teaching names. Application code keeps the usual RxJS names.

| RxJS name | Teaching name | Responsibility |
| --- | --- | --- |
| `operate()` | `createOperatorFunction()` | Prepare a reusable operator from the initializer. |
| `lift()` | **`createObservableWithOperator()`** | Create an Observable that remembers its source and operator. |
| `subscribe()` | `subscribe()` | Activate the stage and supply the destination Subscriber to the stored operator. |
| `init()` | `connect(source, destination)` | Start a fresh counter, prepare the receiver and subscribe it to the source. |

Our earlier names were `createPipeableOperator()` and `connectSourceToDestination()`. In the [plain JavaScript demonstration](MIN-18-JavaScript.md#final-demonstration--rewrite-the-names-and-follow-one-apple), `createOperatorFunction()` names the function it returns, and the arguments of `connect(source, destination)` name the two ends.

Four roles appear in three lines of JavaScript. The last line accounts for two of them. We call `subscribe()`, and RxJS invokes the initializer for us.

```js
const firstOnly = take(1)                          // calls operate()
const firstApple$ = apples$.pipe(firstOnly)         // calls lift()
const connection = firstApple$.subscribe(showApple) // triggers init()
```

**Our preferred name for `lift()` is `createObservableWithOperator()`.** We also considered `createLinkedObservable()` and `createOperatorObservable()`. The preferred name tells us both what we create and what we attach to it. We reserve **connect** for the work of `init()` during subscription. With a cold conveyor, the first two lines can run without a single apple moving.

#### 5. The essential insight

> **`operate()` prepares the instructions.**  
> **`lift()` remembers the instructions and their source.**  
> **`subscribe()` supplies the destination.**  
> **`init()` executes the instructions to establish the connection.**

**`init()` is where the static description of a reactive computation becomes an active reactive computation.**

### A functional rewrite without `this`

**Can we give the destination a name in the parameter list?** Look at the one line that [RxJS 7.8.2 executes at subscription](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/Observable.ts#L209-L221).

```js
operator.call(subscriber, source)
```

Read it twice. First imagine that `operator` is a function. Then imagine that it is an object with a method named `call`. The line stays exactly the same. What changes is how JavaScript passes the two arguments.

| What `lift()` stores | Where `subscriber` goes | Where `source` goes |
| --- | --- | --- |
| A function, as in RxJS’s `operate()` | Becomes `this` through `Function.prototype.call` | First parameter, `liftedSource` |
| An object with its own `call` method | First parameter, `destination` | Second parameter, `liftedSource` |

RxJS’s [internal Operator interface](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/Operator.ts#L7-L9) asks for a `call` method. An ordinary JavaScript object can supply it. The choice to read `this` comes from the function wrapper in `operate()`. We can keep the Observable class, its `lift()` method and its `subscribe()` implementation unchanged.

```js
function createObservableWithOperator(source, connect) {
  return source.lift({
    call(destination, liftedSource) {
      try {
        return connect(liftedSource, destination)
      } catch (error) {
        destination.error(error)
      }
    }
  })
}
```

**During composition**, `lift()` remembers the source and the object. **During subscription**, RxJS calls the method with both arguments. The method puts them in the order our initializer expects, passes any cleanup back to RxJS and reports a failure to the destination if connecting throws.

The easiest way to check whether the method depends on `this` is to detach it from its object. Our [verification tests](../examples/verify-operator-function.mjs) do exactly that.

```js
const invoke = operator.call
invoke(destination, source)
```

The rewritten method still connects the same two ends. A custom `lift()` that requires a function could distinguish the two implementations. Our comparison covers the RxJS 7.8.2 calling convention, including [the override on Subject](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/Subject.ts#L45-L50).

**Try the [apple conveyor](../examples/lift-in-javascript.mjs).** One description serves two displays. The first receives 150 g, 180 g and completion. The second uses `take(1)` and receives 150 g and completion. This cold conveyor starts separately for each display. The second run stops before B.

```bash
node examples/lift-in-javascript.mjs
node --test examples/verify-operator-function.mjs
```

[Read the complete JavaScript rewrite and its eight checks](MIN-18-JavaScript.md#final-demonstration--rewrite-the-names-and-follow-one-apple).

> **The source is known during composition. The destination becomes known during subscription. `connect(source, destination)` brings them together.**

### The `lift()` workflow in sequence diagrams

Imagine a cold conveyor scheduled to deliver apples A, B and C at 10, 20 and 30 ms after subscription. Closing the connection cancels pending deliveries. We want just the first apple.

```js
const firstOnly = take(1)
const result$ = source$.pipe(firstOnly)
const connection = result$.subscribe(display)
```

**Which line runs `lift()`? Which line starts the conveyor?** Applying `firstOnly` on the second line runs `lift()`. Only the third line opens a connection. We could pause for five minutes between the second and third lines and still receive A ten milliseconds after subscribing.

On the first line, `take` accepts a number and returns a function. That alone makes it a higher-order function. Compare it with `filter(isPositive)`. One factory takes a count, the other a predicate. Both use `operate(init)` to turn their own subscription logic into a reusable `OperatorFunction`.

#### 1. From configuration to termination

Read from top to bottom. The first lane groups the application with the destination Subscriber that RxJS creates for its display. The operator lane follows the functions behind `take(1)`. The separate `takeSubscriber` lane shows the receiver created for this run.

```mermaid
sequenceDiagram
    autonumber
    participant A as App and destination
    participant R as Result Observable
    participant O as Operator logic
    participant T as takeSubscriber
    participant S as Source Observable

    rect rgba(75, 145, 235, 0.12)
        Note over A,S: Configuration
        A->>O: take(1)
        O->>O: operate(init)
        O-->>A: firstOnly
    end
    rect rgba(52, 170, 105, 0.12)
        Note over A,S: Composition
        A->>S: pipe(firstOnly)
        S->>O: firstOnly(source)
        O->>S: lift(operator)
        S->>R: Store source and operator on result$
        S-->>O: Result Observable
        O-->>S: Result Observable
        S-->>A: result$
    end
    Note over A,S: Time may pass. The source is still idle.
    rect rgba(232, 164, 43, 0.14)
        Note over A,S: Activation at 0 ms
        A->>R: subscribe(display)
        R->>A: Create destination Subscriber
        R->>O: operator.call(destination, source)
        O->>O: init(source, destination)
        O->>O: Set seen to zero
        O->>T: createOperatorSubscriber
        T->>A: destination.add(this)
        O->>S: subscribe(takeSubscriber)
        R-->>A: Return Subscription
    end
    rect rgba(151, 99, 215, 0.12)
        Note over A,S: Execution at 10 ms
        S->>T: next(A)
        T->>T: Increment seen to one
        T->>A: destination.next(A)
    end
    rect rgba(225, 95, 95, 0.12)
        Note over A,S: Termination at 10 ms
        T->>A: destination.complete()
        A->>T: Unsubscribe linked receiver
        T->>S: Run source teardown
        Note over T,S: Cancel B and C
    end
```

The link established by [`destination.add(this)`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/Subscriber.ts#L47-L55) explains why the last two deliveries disappear. When [`take(1)` requests completion](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/take.ts#L53-L70), the destination [completes the display and unsubscribes](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/Subscriber.ts#L124-L131). That closes its linked receiver and releases this source connection.

Here `subscribe()` returns before A arrives because the source schedules A for later. With a synchronous source such as `of(A, B, C)`, delivery and teardown can both finish before `subscribe()` returns.

#### 2. The same workflow with our user-friendly names

Zoom in on the first three lines. With one operator, `source$.pipe(firstOnly)` calls `firstOnly(source$)`. This diagram uses the functional rewrite. The destination has its own lane so we can see when it enters the picture.

```mermaid
sequenceDiagram
    autonumber
    participant A as Application
    participant O as Operator logic
    participant S as Source Observable
    participant R as Result Observable
    participant D as Destination Subscriber

    rect rgba(75, 145, 235, 0.12)
        Note over A,D: Construction time
        A->>O: take(1)
        O->>O: createOperatorFunction(connect)
        O-->>A: firstOnly
        A->>O: firstOnly(source)
        O->>O: createObservableWithOperator(source, connect)
        O->>S: lift(operator)
        S->>R: Store source and operator
        S-->>O: Result Observable
        O-->>A: result$
    end
    rect rgba(52, 170, 105, 0.12)
        Note over A,D: Subscription time
        A->>R: subscribe(display)
        R->>D: Create destination
        R->>O: operator.call(destination, source)
        O->>O: connect(source, destination)
        O->>D: Link the new takeSubscriber
        O->>S: subscribe(takeSubscriber)
        R-->>A: Return Subscription
    end
```

#### 3. Where source and destination meet

For `take(1)`, the initializer has three responsibilities. It starts the counter, defines how to react to each value and links the receiver to the destination before subscribing upstream.

```mermaid
flowchart TD
    S["Source remembered during composition"] -->|source| I["init(source, destination)"]
    D["Subscriber supplied at activation"] -->|destination| I
    I --> C["Start the counter at zero"]
    I --> P["Define how to handle the first value"]
    I --> L["Link cancellation to the destination"]
    C --> T["takeSubscriber"]
    P --> T
    L --> T
    T --> U["source.subscribe(takeSubscriber)"]
```

#### 4. One description, two subscriptions

Keep `result$` and subscribe two displays independently. With no sharing, how many times does each step run?

| Step | When it runs | Calls |
| --- | --- | ---: |
| `take(1)` | Call the factory with a count of one | 1 |
| `operate(init)` | Create the reusable operator function | 1 |
| `source.lift(operator)` | Apply the function once to this source | 1 |
| `result$.subscribe(display)` | Once per display | 2 |
| `operator.call(destination, source)` | Once per activation | 2 |
| `init(source, destination)` | Start a fresh counter for each connection | 2 |
| `createOperatorSubscriber(...)` | Prepare one receiver per connection | 2 |
| `source.subscribe(takeSubscriber)` | Open one source connection per display | 2 |

Both displays get a first apple because each subscription owns its own counter. If the second display subscribes at 40 ms, it receives its A at 50 ms, long after the first connection closed at 10 ms.

#### 5. The essential architectural insight

**The `lift()` workflow is a collaboration of functions separated in responsibility and in time.**

> **RxJS constructs the description of a computation during composition and constructs the machinery of that computation during subscription.**

One description can give rise to many independent executions. [Moving `share()` across an operator](#what-happens-when-two-displays-share-one-conveyor) changes which work those executions share.

### Run the checks

After the [one-time installation](../README.md#run-the-examples), run `node --test examples/verify-min-18.mts` for the nine runtime tests. Node strips the types. To verify all 14 substitutions against the RxJS 7.8.2 declarations, run the following from the repository root. Six checks cover Observable, Observer and Subject. Eight more test the operator input alone, the output alone, both together and the case where one type occupies both positions.

```bash
npm install --no-save --no-package-lock rxjs@7.8.2 typescript@5.9.3 @types/node@24.19.5
npx tsc --strict --noEmit --target es2022 --module nodenext examples/verify-min-18.mts
```

The checks use the complete declared types. TypeScript [checks method parameters differently from function properties](https://www.typescriptlang.org/docs/handbook/release-notes/typescript-2-6.html#strict-function-types). A smaller interface with only a `next` method can give different results.

## Final Conclusion — Why RxJS 5 introduced `lift()`

**Performance was the original engineering motivation. Observer transformation was the conceptual breakthrough. Control over reactive execution was the architectural gain.**

RxJS 5 needed an efficient way to connect operators that make very different decisions. Look at the source of [`map`](https://github.com/ReactiveX/rxjs/blob/5.5.12/src/operators/map.ts#L44), [`take`](https://github.com/ReactiveX/rxjs/blob/5.5.12/src/operators/take.ts#L47) and [`mergeMap`](https://github.com/ReactiveX/rxjs/blob/5.5.12/src/operators/mergeMap.ts#L81) in RxJS 5.5.12. **All three call `source.lift(...)`.** Even the merge policy behind `flatMap` uses the same mechanism as a simple map.

### The practical motivation — Performance

Weighing an apple needs one calculation. Expressing it as `flatMap(apple => of(weigh(apple)))` adds an inner Observable and a subscription for every apple. [Paul Taylor’s example](https://www.youtube.com/watch?v=FwsITFVks38&t=101s) illustrates the cost of that possible construction. A map can instead prepare one receiver per subscription and reuse it for every apple. The [RxJS 5 proposal](https://github.com/ReactiveX/rxjs/issues/60) also aimed to reduce temporary closures and shorten the subscription call stack.

### The architectural gain — Control

A `flatMap` projection decides what one input contributes. The merge policy decides when the result can complete. That explains why the singleton inner in our experiment finished at 10 ms while the display remained exposed to the error at 30 ms.

With `lift()`, each operator can define how its receiver handles values, errors and completion, and how it links the upstream subscription to the destination. The receiver for `take(1)` can complete the display after A and release its connection immediately. **Deciding which values to deliver and deciding when to terminate a subscription are fundamentally different responsibilities.**

### The conceptual insight — Change of perspective

[Taylor credits Erik Meijer](https://www.youtube.com/watch?v=FwsITFVks38&t=163s) with suggesting the change. Our interpretation through variance gives us two ways to read one map. Looking forward, we turn a source of apples into a source of weights. Looking backward, we turn a receiver of weights into a receiver of apples. The same `weigh` function serves both directions.

During **Description** and **Composition**, [`lift()`](https://github.com/ReactiveX/rxjs/blob/5.5.12/src/Observable.ts#L69-L74) records the source and operator on a new Observable. At **Activation**, [`subscribe()`](https://github.com/ReactiveX/rxjs/blob/5.5.12/src/Observable.ts#L195-L203) invokes the operator to prepare the receiver. During **Execution**, notifications travel through the connected Subscribers. At **Termination**, the subscription links determine which resources are released.

> **With `flatMap`, we compose reactive computations. With `lift`, we construct the machinery that executes reactive computations.**

[Return to RxJS Minimal](../README.md) · [Research roadmap](ROADMAP.md)
