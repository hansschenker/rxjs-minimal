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

Here is the [RxJS 7.8.2 helper](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/util/lift.ts#L5-L32) rewritten in plain JavaScript. We keep the source’s own `lift()` method. We give the step that calls it a name, `createObservableWithOperator()`, so we can see exactly where the new Observable comes from.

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

### Read the code in two passes

**First pass, before subscription.** Calling `createOperatorFunction(connect)` gives us `applyTo`. When `pipe` gives it a source, `hasLift` checks for a callable `lift` method. If that check fails, the caller gets a `TypeError` immediately. Otherwise `source.lift(...)` creates the result Observable. On a plain Observable, [the real method](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/Observable.ts#L60-L65) stores the source and the function we named `onSubscribe`. That function has yet to run.

**Second pass, when a display subscribes.** RxJS prepares a Subscriber for the display. In [the subscription code](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/Observable.ts#L209-L221), the essential call is `operator.call(subscriber, source)`. With our names that reads as follows.

```js
onSubscribe.call(destination, source)
```

JavaScript gives `call` a special first argument. It becomes `this` inside `onSubscribe`. The second argument becomes `liftedSource`. That is why we use a regular function here. An arrow would keep the surrounding `this`.

| Inside `onSubscribe` | In everyday language |
| --- | --- |
| `const destination = this` | Give the display’s Subscriber a name. |
| `return connect(liftedSource, destination)` | Connect the two ends and pass any cleanup back to RxJS. |
| `destination.error(error)` | If the connection attempt throws, let the display know through its error handler. |

We keep `liftedSource` as a separate argument because a custom `lift` method can supply a different source. The `try` block covers the call to `connect`. Errors in a later delivery are handled by the receiver that processes that delivery.

### Supply the one rule that is specific to apples

Our [runnable example](../examples/lift-in-javascript.mjs) uses the same internal [receiver helper as RxJS 7.8.2's `map`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/map.ts#L47-L61). The receiver forwards errors and completion and links cancellation to the display. The one line about apples is `destination.next(apple.grams)`.

```js
import { of } from 'rxjs'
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
weights$.subscribe(grams => console.log(grams))
```

Follow the last three lines. The first prepares the rule. The second remembers the source and how to connect. Only the third starts the conveyor. The display receives **150**, then **180**, then completion. Run just the last line again and the same description starts another run.

> **`operate()` prepares the work. `lift()` remembers the work and its source. `subscribe()` supplies the destination. `connect()` brings them together.**

### Run the demonstration

The [JavaScript rewrite](../examples/operator-function.mjs) is a teaching exercise tied to RxJS 7.8.2 internals. For application code, use the public `map` from the opening example. After the [one-time installation](../README.md#run-the-examples), run these commands from the repository root.

```bash
node examples/lift-in-javascript.mjs
node --test examples/verify-operator-function.mjs
```

The demonstration prints when the conveyor starts and counts the extra subscriptions in the `flatMap` example. [Five checks](../examples/verify-operator-function.mjs) compare our rewrite with the original `operate()` for unsupported sources, custom lifting, independent cleanup, failure during connection and early cancellation with `take(1)`.

[Follow the calls in the sequence diagrams](MIN-18.md#the-lift-workflow-in-sequence-diagrams) · [Explore when a parameter is evaluated in MIN-19](MIN-19.md)
