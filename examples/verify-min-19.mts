// MIN-19 · RxJS 7.8.2 · Run with node --test examples/verify-min-19.mts
import { deepStrictEqual, strictEqual, throws } from 'node:assert/strict'
import { test } from 'node:test'
import { EMPTY, NEVER, Subject, defer, filter, of, retry, share, take, takeWhile } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import {
  atDefinition, perSubscription, perValue, parameterize, keepAtLeast, marginAbove, takeWithCount,
  type Apple
} from './min-19.mts'

const a: Apple = { id: 'A', grams: 150 }
const b: Apple = { id: 'B', grams: 150 }
const c: Apple = { id: 'C', grams: 150 }
const clock = () => new TestScheduler((actual, expected) => deepStrictEqual(actual, expected))

test('even with no apples, definition and subscription are observable separately', () => {
  const reads = [0, 0, 0]
  const count = (position: number) => () => {
    reads[position] += 1
    return 140
  }
  const minima = [atDefinition(count(0)), perSubscription(count(1)), perValue(count(2))]
  deepStrictEqual(reads, [1, 0, 0])
  const displays = minima.map(minimum => EMPTY.pipe(keepAtLeast(minimum)))
  deepStrictEqual(reads, [1, 0, 0])
  let completions = 0
  for (const display of displays) {
    const observer = { complete: () => { completions += 1 } }
    display.subscribe(observer)
    display.subscribe(observer)
  }
  strictEqual(completions, 6)
  deepStrictEqual(reads, [1, 2, 0])
})

test('two independent subscriptions read the minimum 1, 2 or 6 times', () => {
  const scheduler = clock()
  scheduler.run(({ cold, expectObservable, expectSubscriptions, flush }) => {
    const apples = { a, b, c }
    const source = cold<Apple>('10ms a 9ms b 9ms c 4ms |', apples)
    let minimum = 140
    const reads: string[] = []
    const record = (mode: string) => () => {
      reads.push(mode + ' @ ' + scheduler.now() + ' ms = ' + minimum)
      return minimum
    }

    const fixed = source.pipe(keepAtLeast(atDefinition(record('definition'))))
    const snapshot = source.pipe(keepAtLeast(perSubscription(record('subscribe'))))
    const current = source.pipe(keepAtLeast(perValue(record('value'))))
    deepStrictEqual(reads, ['definition @ 0 ms = 140'])

    // Turn the dial before the first subscription, then between apples.
    minimum = 160
    for (const [ms, grams] of [[15, 140], [25, 160], [35, 140], [55, 160], [65, 140]]) {
      scheduler.schedule(() => { minimum = grams }, ms)
    }

    expectObservable(fixed).toBe('10ms a 9ms b 9ms c 4ms |', apples)
    expectObservable(snapshot).toBe('35ms |')
    expectObservable(current).toBe('20ms b 14ms |', apples)
    const second = '40ms ^'
    expectObservable(fixed, second).toBe('50ms a 9ms b 9ms c 4ms |', apples)
    expectObservable(snapshot, second).toBe('50ms a 9ms b 9ms c 4ms |', apples)
    expectObservable(current, second).toBe('50ms a 19ms c 4ms |', apples)
    expectSubscriptions(source.subscriptions).toBe([
      '^ 34ms !', '^ 34ms !', '^ 34ms !',
      '40ms ^ 34ms !', '40ms ^ 34ms !', '40ms ^ 34ms !'
    ])
    flush()
    deepStrictEqual(reads, [
      'definition @ 0 ms = 140', 'subscribe @ 0 ms = 160',
      'value @ 10 ms = 160', 'value @ 20 ms = 140', 'value @ 30 ms = 160',
      'subscribe @ 40 ms = 140',
      'value @ 50 ms = 140', 'value @ 60 ms = 160', 'value @ 70 ms = 140'
    ])
  })
})

test('the same parameterization supports filtering and mapping, with a fresh index per subscription', () => {
  const minimum = perValue((_: Apple, index: number) => 140 + 10 * index)
  const ids: string[] = []
  const margins: number[] = []
  of(a, b, c).pipe(keepAtLeast(minimum)).subscribe(apple => ids.push(apple.id))
  of(a, b, c).pipe(marginAbove(minimum)).subscribe(value => margins.push(value))
  deepStrictEqual(ids, ['A', 'B'])
  deepStrictEqual(margins, [10, 0, -10])
})

test('choosing a predicate twice and testing six apples are separate operations', () => {
  type Predicate = (apple: Apple) => boolean
  let selections = 0
  let evaluations = 0
  const chooseRule = perSubscription((): Predicate => {
    selections += 1
    const minimum = selections === 1 ? 140 : 160
    return apple => {
      evaluations += 1
      return apple.grams >= minimum
    }
  })
  const applyRule = parameterize<Apple, Predicate, Apple>(chooseRule, read =>
    filter((apple, index) => {
      const matches = read(apple, index)
      return matches(apple)
    })
  )
  const display = of(a, b, c).pipe(applyRule)
  const first: string[] = []
  const second: string[] = []
  display.subscribe(apple => first.push(apple.id))
  display.subscribe(apple => second.push(apple.id))
  deepStrictEqual(first, ['A', 'B', 'C'])
  deepStrictEqual(second, [])
  strictEqual(selections, 2)
  strictEqual(evaluations, 6)
})

test('cancellation after B prevents the third read and delivery', () => {
  const seen: string[] = []
  const minimum = perValue((apple: Apple) => {
    seen.push(apple.id)
    return apple.id === 'A' ? 160 : 140
  })
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const source = cold<Apple>('-a-b-c-|', { a, b, c })
    expectObservable(source.pipe(keepAtLeast(minimum), take(1))).toBe('---(b|)', { b })
    expectSubscriptions(source.subscriptions).toBe('^--!')
  })
  deepStrictEqual(seen, ['A', 'B'])
})

test('one shared filter reads once, two filters on a shared source read twice', () => {
  for (const beforeShare of [true, false]) {
    const source = new Subject<Apple>()
    let reads = 0
    const check = keepAtLeast(perSubscription(() => {
      reads += 1
      return 140
    }))
    const display = beforeShare ? source.pipe(check, share()) : source.pipe(share(), check)
    const ids: string[] = []
    display.subscribe(apple => ids.push(apple.id))
    display.subscribe(apple => ids.push(apple.id))
    source.next(a)
    source.complete()
    deepStrictEqual(ids, ['A', 'A'])
    strictEqual(reads, beforeShare ? 1 : 2)
  }
})

test('one display can open the filter twice when retry is downstream', () => {
  for (const beforeRetry of [true, false]) {
    const scheduler = clock()
    const reads: number[] = []
    scheduler.run(({ cold, expectObservable, expectSubscriptions }) => {
      const source = cold<Apple>('-a-#', { a })
      const check = keepAtLeast(perSubscription(() => {
        reads.push(scheduler.now())
        return reads.length === 1 ? 140 : 160
      }))
      const display = beforeRetry ? source.pipe(check, retry(1)) : source.pipe(retry(1), check)
      expectObservable(display).toBe(beforeRetry ? '-a----#' : '-a--a-#', { a })
      expectSubscriptions(source.subscriptions).toBe(['^--!', '---^--!'])
    })
    deepStrictEqual(reads, beforeRetry ? [0, 3] : [0])
  }
})

test('the evaluation time determines how an exception reaches the caller', () => {
  const error = new Error('minimum unavailable')
  const fail = (): number => { throw error }
  throws(() => atDefinition(fail), error)
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const source = cold<Apple>('--a--|', { a })
    expectObservable(source.pipe(keepAtLeast(perSubscription(fail)))).toBe('#', {}, error)
    expectObservable(source.pipe(keepAtLeast(perValue(fail)))).toBe('--#', {}, error)
    expectSubscriptions(source.subscriptions).toBe(['^-!'])
  })
})

test('a count can be fixed at definition or refreshed before each source subscription', () => {
  let count = 1
  const fixed = takeWithCount<Apple>(atDefinition(() => count))
  const fresh = takeWithCount<Apple>(perSubscription(() => count))
  const source = of(a, b, c)
  const collect = (operator: typeof fixed) => {
    const ids: string[] = []
    source.pipe(operator).subscribe(apple => ids.push(apple.id))
    return ids
  }
  count = 2
  deepStrictEqual(collect(fixed), ['A'])
  deepStrictEqual(collect(fresh), ['A', 'B'])
  count = 3
  deepStrictEqual(collect(fixed), ['A'])
  deepStrictEqual(collect(fresh), ['A', 'B', 'C'])
})

test('take(0) completes without connecting, a decision on the first value waits forever', () => {
  let connections = 0
  const silent = defer(() => {
    connections += 1
    return NEVER
  })
  const zero = takeWithCount<never>(perSubscription(() => 0))
  const done = silent.pipe(zero).subscribe()
  strictEqual(done.closed, true)
  strictEqual(connections, 0)

  const waiting = silent.pipe(takeWhile(() => false)).subscribe()
  strictEqual(waiting.closed, false)
  strictEqual(connections, 1)
  waiting.unsubscribe()
})

// Compile-time check. Node never invokes this function.
function checkTimingConstraint() {
  // @ts-expect-error A reader that needs an apple cannot decide whether to open the source.
  takeWithCount<Apple>(perValue((apple: Apple) => apple.grams))
}
