// Compare the teaching names with the internal implementation shipped in RxJS 7.8.2.
import { deepStrictEqual, strictEqual, throws } from 'node:assert/strict'
import { test } from 'node:test'
import { NEVER, of, take, tap } from 'rxjs'
import { hasLift as originalHasLift, operate } from 'rxjs/internal/util/lift'
import { createOperatorSubscriber } from 'rxjs/internal/operators/OperatorSubscriber'
import { createOperatorFunction, hasLift } from './operator-function.mjs'

const implementations = [operate, createOperatorFunction]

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

test('the source chooses how to lift and supplies the actual source to the saved function', () => {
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
    const weigh = create((source, destination) => {
      const receiver = createOperatorSubscriber(destination, apple => destination.next(apple.grams))
      source.subscribe(receiver)
    })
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
