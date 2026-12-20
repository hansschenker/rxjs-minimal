// Compare the teaching names with the internal implementation shipped in RxJS 7.8.2.
import { deepStrictEqual, strictEqual, throws } from 'node:assert/strict'
import { test } from 'node:test'
import { NEVER, Subject, of, take, tap } from 'rxjs'
import { hasLift as originalHasLift, operate } from 'rxjs/internal/util/lift'
import { createOperatorSubscriber } from 'rxjs/internal/operators/OperatorSubscriber'
import { createOperatorFunction, hasLift } from './operator-function.mjs'

const implementations = [operate, createOperatorFunction]

function connect(source, destination) {
  const receiver = createOperatorSubscriber(destination, apple => {
    destination.next(apple.grams)
  })
  source.subscribe(receiver)
}

test('an unsupported source fails when the operator is applied', () => {
  for (const source of [null, undefined, {}, { lift: 3 }, of(1), { lift() {} }]) {
    strictEqual(hasLift(source), originalHasLift(source))
    if (hasLift(source)) continue
    for (const create of implementations) {
      const applyTo = create(() => {})
      throws(() => applyTo(source), {
        name: 'TypeError', message: 'Unable to lift unknown Observable type'
      })
    }
  }
})

test('the source chooses how to lift and supplies the actual source to the saved operator', () => {
  for (const create of implementations) {
    const result = {}
    let saved
    const original = {
      lift(operator) {
        strictEqual(this, original)
        saved = operator
        return result
      }
    }
    const liftedSource = of(1)
    const display = {}
    const cleanup = () => {}
    let calls = 0
    const applyTo = create((source, destination) => {
      calls += 1
      strictEqual(source, liftedSource)
      strictEqual(destination, display)
      return cleanup
    })
    strictEqual(applyTo(original), result)
    strictEqual(calls, 0)
    strictEqual(saved.call(display, liftedSource), cleanup)
    strictEqual(calls, 1)
  }
})

test('the rewritten operator owns call and accepts both arguments even when detached', () => {
  const source = of(150)
  const destination = {}
  const cleanup = () => {}
  const connect = (input, output) => {
    strictEqual(input, source)
    strictEqual(output, destination)
    return cleanup
  }
  const original = source.pipe(operate(connect)).operator
  const rewritten = source.pipe(createOperatorFunction(connect)).operator
  strictEqual(original.call, Function.prototype.call)
  strictEqual(original.call(destination, source), cleanup)
  strictEqual(typeof rewritten, 'object')
  strictEqual(Object.hasOwn(rewritten, 'call'), true)
  const invoke = rewritten.call
  strictEqual(invoke(destination, source), cleanup)
})

test('the detached method sends a thrown setup error to the supplied destination', () => {
  const failure = new Error('scale unavailable')
  const errors = []
  const fail = createOperatorFunction(() => { throw failure })
  const invoke = NEVER.pipe(fail).operator.call
  invoke({ error: error => errors.push(error) }, NEVER)
  deepStrictEqual(errors, [failure])
})

test('Subject.lift lets two displays disconnect independently from one live conveyor', () => {
  for (const create of implementations) {
    const apples = new Subject()
    const weigh = create(connect)
    const weights = apples.pipe(weigh)
    const first = []
    const second = []
    const left = weights.subscribe(grams => first.push(grams))
    const right = weights.subscribe({
      next: grams => second.push(grams),
      complete: () => second.push('done')
    })
    apples.next({ grams: 150 })
    left.unsubscribe()
    strictEqual(right.closed, false)
    apples.next({ grams: 180 })
    apples.complete()
    deepStrictEqual(first, [150])
    deepStrictEqual(second, [150, 180, 'done'])
    strictEqual(right.closed, true)
  }
})

test('two subscriptions own their own cleanup, and closing one twice releases it once', () => {
  for (const create of implementations) {
    const opened = []
    const closed = []
    const result = NEVER.pipe(create((source, destination) => {
      strictEqual(source, NEVER)
      opened.push(destination)
      return () => closed.push(destination)
    }))
    strictEqual(opened.length, 0)
    const first = result.subscribe()
    const second = result.subscribe()
    strictEqual(opened[0], first)
    strictEqual(opened[1], second)
    first.unsubscribe()
    first.unsubscribe()
    strictEqual(second.closed, false)
    second.unsubscribe()
    deepStrictEqual(closed, [first, second])
  }
})

test('a failure in connect reaches the destination error handler during subscription', () => {
  for (const create of implementations) {
    const failure = new Error('cannot connect')
    const errors = []
    const result = NEVER.pipe(create(() => { throw failure }))
    const subscription = result.subscribe({ error: error => errors.push(error) })
    deepStrictEqual(errors, [failure])
    strictEqual(subscription.closed, true)
  }
})

test('take(1) closes the linked receiver before a synchronous second apple arrives', () => {
  for (const create of implementations) {
    const seen = []
    const received = []
    const weigh = create(connect)
    of({ grams: 150 }, { grams: 180 }).pipe(
      tap(apple => seen.push(apple.grams)), weigh, take(1)
    ).subscribe({
      next: grams => received.push(grams),
      complete: () => received.push('done')
    })
    deepStrictEqual(seen, [150])
    deepStrictEqual(received, [150, 'done'])
  }
})
