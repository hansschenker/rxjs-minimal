# MIN-18 in plain JavaScript — From `flatMap()` to `lift()`

[RxJS Minimal](../README.md) · [Run the example](../examples/lift-in-javascript.mjs) · [Full MIN-18](MIN-18.md) · RxJS 7.8.2

**Research direction** — Hans Schenker  
**Explanation and executable example** — ChatGPT (OpenAI)

## A conveyor sends apples. A display expects grams.

Apple A weighs 150 g. Apple B weighs 180 g. We want the display to show **150** and **180**.

Here is an entire custom operator. You can write it with the public RxJS function `map`.

```js
import { map, of } from 'rxjs'

const apples$ = of({ grams: 150 }, { grams: 180 })
const weighApples = map(apple => apple.grams)
const weights$ = apples$.pipe(weighApples)

weights$.subscribe(grams => console.log(grams))
```

The first three lines after the import describe the work. The last line starts it. This conveyor delivers both apples immediately, then completes. Another subscription starts a fresh run.

In [*How To Build Your Own RxJS Operators* at 19:16](https://www.youtube.com/watch?v=E6R_1QB8q4o&t=1156s), Ben Lesh says that most developers can get by without these details. He goes on to show how `lift()` works. Let’s see how much we can explain with just ordinary JavaScript functions.

## Why did the RxJS 5 team look beyond `flatMap()`?

Imagine that every time an apple arrives, we start a second, tiny conveyor. It delivers one number and immediately stops. That works.

```js
import { mergeMap } from 'rxjs'

apples$.pipe(mergeMap(apple => of(apple.grams)))
  .subscribe(grams => console.log(grams))
```

In RxJS 7.8.2, [`flatMap` is another name for `mergeMap`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/flatMap.ts). The inner `of(...)` creates the tiny conveyor. With two apples, RxJS subscribes to two little Observables to get two numbers.

**What if we fitted the scale to the display once, when the display connects?** Now the conveyor can send apples directly to the scale. The scale passes each weight to the display.

```js
function makeAppleReceiver(showWeight) {
  return function receiveApple(apple) {
    showWeight(apple.grams)
  }
}

const receiveApple = makeAppleReceiver(grams => console.log(grams))
receiveApple({ grams: 150 })
receiveApple({ grams: 180 })
```

We started with a function that accepts a **number**. We used it to make a function that accepts an **apple**. We built the receiver from the display back toward the source. Apples and weights still travel forward.

[Paul Taylor’s example at 01:41](https://www.youtube.com/watch?v=FwsITFVks38&t=101s) explains the extra work. [At 02:43](https://www.youtube.com/watch?v=FwsITFVks38&t=163s) he credits Erik Meijer with suggesting a change in how RxJS builds operators. [At 04:23](https://www.youtube.com/watch?v=FwsITFVks38&t=263s) he makes clear that building `map` out of `flatMap` was a thought experiment.

**The change was in how operators are built.** RxJS 5 introduced `lift()` as a common way to attach an operator to its source. We can still use `flatMap()` when each input really does start another Observable. In RxJS 7.8.2 even [`mergeMap`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeMap.ts#L81-L94) uses [`operate()`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/util/lift.ts#L17-L32), which calls `lift()` when the operator is applied.

## Why do we need several calls?

When we write `map(apple => apple.grams)`, we know how to weigh an apple. We can reuse that rule on any conveyor. When we apply the rule to `apples$`, we know the conveyor. **We still have no display.** That arrives later, through `subscribe()`.

| What happens | RxJS 7.8.2 | Our JavaScript name |
| --- | --- | --- |
| Make a function we can pass to `pipe` | `operate(init)` | `createOperatorFunction(connect)` |
| Make a new description that remembers the source and the work | `source.lift(operator)` | `createObservableWithOperator(source, connect)` |
| Supply the display and start a run | `subscribe(...)` | `subscribe(destination)` |
| Prepare the receiver and subscribe it to the source | `init(source, destination)` | `connect(source, destination)` |

The first two actions happen while we describe the work. The last two happen each time a display connects. The display can arrive five minutes later, twice or never.

## Final demonstration — Rewrite the names and follow one apple

We can keep [RxJS’s actual `lift()` method](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/Observable.ts#L60-L65) and give both ends of the connection ordinary parameter names. Here is the complete [functional rewrite](../examples/operator-function.mjs) of `hasLift()` and `operate()`.

```js
export function hasLift(source) {
  return typeof source?.lift === 'function'
}

export function createOperatorFunction(connect) {
  return function applyTo(source) {
    if (!hasLift(source)) {
      throw new TypeError('Unable to lift unknown Observable type')
    }
    return createObservableWithOperator(source, connect)
  }
}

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

### Read the code in two passes

**First pass, before subscription.** Calling `createOperatorFunction(connect)` gives us `applyTo`. When `pipe` gives it a source, `hasLift` checks for a callable `lift` method. If that check fails, the caller gets a `TypeError` immediately. Otherwise `source.lift(...)` creates the result Observable. It remembers the source and an object with a method called `call`. The conveyor is still idle.

**Second pass, when a display subscribes.** RxJS prepares a Subscriber for the display. [The subscription code](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/Observable.ts#L209-L221) makes one call.

```js
operator.call(subscriber, source)
```

The first argument arrives as `destination`. The second arrives as `liftedSource`. We pass them on as `connect(liftedSource, destination)`, in the same order we would say “connect the conveyor to the display”.

### Where did `this` go?

In our first translation of [RxJS’s `operate()`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/util/lift.ts#L17-L32), we gave `lift()` a function.

```js
function createObservableWithOperator(source, connect) {
  return source.lift(function onSubscribe(liftedSource) {
    const destination = this
    try {
      return connect(liftedSource, destination)
    } catch (error) {
      destination.error(error)
    }
  })
}
```

A function already has a `call` method, inherited from `Function.prototype`. Calling `onSubscribe.call(subscriber, source)` makes `subscriber` the function’s `this`. Replacing that function with an arrow would lose the supplied destination.

Our rewrite changes what we pass into `lift()`. The object supplies its **own** method called `call`. That method gets both arguments directly and never reads `this`. RxJS can keep using exactly the same subscription code.

| Expression in the rewrite | What it does |
| --- | --- |
| `call(destination, liftedSource)` | Names the receiving Subscriber and the source explicitly. |
| `return connect(liftedSource, destination)` | Connects them and passes any cleanup back to RxJS. |
| `destination.error(error)` | Reports a failure if the connection attempt throws. |

A custom `lift()` can supply a different source, so we use the `liftedSource` it passes. A custom implementation that requires its argument to be a function could reject our object. The [RxJS 7.8.2 Operator interface](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/Operator.ts#L7-L9) only requires a `call` method.

### Supply the one rule that is specific to apples

Our [runnable example](../examples/lift-in-javascript.mjs) uses the same internal [receiver helper as RxJS 7.8.2's `map`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/map.ts#L47-L61). The receiver forwards errors and completion and links cancellation to the display. The one line about apples is `destination.next(apple.grams)`.

```js
import { of, take } from 'rxjs'
import { createOperatorSubscriber } from 'rxjs/internal/operators/OperatorSubscriber'
import { createOperatorFunction } from './operator-function.mjs'

function connect(source, destination) {
  const receiver = createOperatorSubscriber(destination, apple => {
    destination.next(apple.grams)
  })
  source.subscribe(receiver)
}

const apples$ = of({ grams: 150 }, { grams: 180 })

const weighApples = createOperatorFunction(connect)
const weights$ = apples$.pipe(weighApples)

weights$.subscribe(grams => console.log('All weights', grams))
weights$.pipe(take(1)).subscribe(grams => console.log('First weight', grams))
```

The [demonstration](../examples/lift-in-javascript.mjs) records which apples the source actually delivers. Each display starts an independent, synchronous run. There is no sharing or scheduling.

| Step | Source deliveries | What the display receives |
| --- | --- | --- |
| Define and apply `weighApples` | None | No display yet |
| Subscribe the first display | A, B | 150 g, 180 g, completion |
| Subscribe the second through `take(1)` | A | 150 g, completion |

The second display supplies a new destination. This time it is the receiver prepared by `take(1)`. It closes the connection after A. The second run stops **before the source delivers B**.

> **`operate()` prepares the work. `lift()` remembers the work and its source. `subscribe()` supplies the destination. `connect()` brings them together.**

### Run the demonstration

The [JavaScript rewrite](../examples/operator-function.mjs) is a teaching exercise tied to RxJS 7.8.2 internals. For application code, use the public `map` from the opening example. After the [one-time installation](../README.md#run-the-examples), run these commands from the repository root.

```bash
node examples/lift-in-javascript.mjs
node --test examples/verify-operator-function.mjs
```

The demonstration also counts the extra subscriptions in the `flatMap` example. The [eight checks](../examples/verify-operator-function.mjs) test the original `operate()` alongside our rewrite and exercise the new method directly.

| Check | What must happen |
| --- | --- |
| Unsupported source | Applying the operator throws a `TypeError`. |
| Custom lifting | The operator honors the supplied source and returns the cleanup function. |
| Detached method | Saving `operator.call` in a variable and invoking it still supplies both arguments. |
| Failure in the detached method | The supplied destination receives the error even outside RxJS subscription code. |
| Live conveyor | With a `Subject`, one display can leave while the other continues. |
| Independent cleanup | Each subscription releases its own resources exactly once. |
| Failure during subscription | A thrown setup error reaches the error handler and closes the subscription. |
| Synchronous cancellation | `take(1)` stops the cold source before B. |

[Follow the calls in the sequence diagrams](MIN-18.md#the-lift-workflow-in-sequence-diagrams) · [Explore when a parameter is evaluated in MIN-19](MIN-19.md)
