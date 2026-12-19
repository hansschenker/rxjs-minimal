// MIN-16 · RxJS 7.8.2 · Run with node --test examples/verify-min-16.mts
import { deepStrictEqual, ok, strictEqual } from 'node:assert/strict'
import { test } from 'node:test'
import {
  EmptyError, Observable, Subject, catchError, of, share, throwError, type Subscription
} from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import {
  firstByComposition, firstByName, firstWithReceiver,
  lastByComposition, lastByName, lastWithReceiver,
  passes, withReceiver, type Search
} from './min-16.mts'

const firstSearches = [firstByName, firstByComposition, firstWithReceiver]
const lastSearches = [lastByName, lastByComposition, lastWithReceiver]
const clock = (): TestScheduler => new TestScheduler(
  (actual: unknown, expected: unknown): void => deepStrictEqual(actual, expected)
)

test('a single name and its expansion both build three lifted stages before any reading', () => {
  // Version-specific inspection of plain Observables, as in MIN-14.
  let opens = 0
  const source$ = new Observable<number>(() => { opens++ })
  for (const search of [firstByName, firstByComposition, lastByName, lastByComposition]) {
    let stage: Observable<unknown> = search(source$, passes)
    for (let i = 0; i < 3; i++) {
      ok(stage.operator)
      ok(stage.source)
      stage = stage.source
    }
    strictEqual(stage, source$)
  }
  strictEqual(opens, 0)
})

const values = { a: 42, b: 65, c: 90 }
const failure = new Error('reader failed')
const absent = Symbol('EmptyError')
const cases = [
  { name: 'two passes', input: '-a-b-c-|', first: '---(b|)', span: '^--!', last: '-------(c|)', end: '^------!' },
  { name: 'empty', input: '--|', first: '--#', span: '^-!', last: '--#', end: '^-!', error: absent },
  { name: 'no pass', input: '-a-a-|', first: '-----#', span: '^----!', last: '-----#', end: '^----!', error: absent },
  { name: 'failure before a match', input: '-a-#', first: '---#', span: '^--!', last: '---#', end: '^--!', error: failure },
  { name: 'failure after a match', input: '-b-#', first: '-(b|)', span: '^!', last: '---#', end: '^--!', error: failure },
  { name: 'leave before a match', input: '-a-b|', cancel: '--!', first: '', span: '^-!', last: '', end: '^-!' },
  { name: 'match then silence', input: '-b----', cancel: '----!', first: '-(b|)', span: '^!', last: '', end: '^---!' }
]

for (const { name, input, cancel, first, span, last, end, error } of cases) {
  test('named, expanded and single-receiver searches agree on ' + name, () => {
    for (const search of [...firstSearches, ...lastSearches]) {
      clock().run(({ cold, expectObservable, expectSubscriptions }) => {
        const scores$ = cold(input, values, failure)
        const result$ = search(scores$, passes).pipe(
          catchError((err: unknown) => throwError(() => err instanceof EmptyError ? absent : err))
        )
        const early = firstSearches.includes(search)
        expectObservable(result$, cancel).toBe(early ? first : last, values, error)
        expectSubscriptions(scores$.subscriptions).toBe(early ? span : end)
      })
    }
  })
}

test('each subscription starts at index zero and receives the original source and object', () => {
  const score = { score: 65 }
  const source$ = of(score, score, score)
  for (const search of [...firstSearches, ...lastSearches]) {
    const calls: number[] = []
    const sources: Observable<typeof score>[] = []
    const result$ = search(source$, (_, index, input$) => {
      calls.push(index)
      sources.push(input$)
      return index === 1
    })
    deepStrictEqual(calls, [])
    for (let attempt = 0; attempt < 2; attempt++) {
      const displayed: unknown[] = []
      result$.subscribe(value => displayed.push(value))
      strictEqual(displayed.length, 1)
      strictEqual(displayed[0], score)
    }
    deepStrictEqual(calls, firstSearches.includes(search) ? [0, 1, 0, 1] : [0, 1, 2, 0, 1, 2])
    ok(sources.every(input$ => input$ === source$))
  }
})

test('undefined can be a match, even when the receiver must store it', () => {
  for (const search of [...firstSearches, ...lastSearches]) {
    const events: unknown[] = []
    search(of(42, undefined), value => value === undefined).subscribe({
      next: value => events.push(value),
      complete: () => events.push('complete')
    })
    deepStrictEqual(events, [undefined, 'complete'])
  }
})

test('a thrown predicate releases a cooperative synchronous reader at the offending score', () => {
  for (const search of [...firstSearches, ...lastSearches]) {
    const events: unknown[] = []
    const scores$ = new Observable<number>(subscriber => {
      subscriber.add(() => events.push('released'))
      for (const score of [42, 65, 90]) {
        if (subscriber.closed) break
        events.push(score)
        subscriber.next(score)
      }
    })
    search(scores$, value => {
      if (value === 65) throw failure
      return false
    }).subscribe({ error: (err: unknown) => events.push(err) })
    deepStrictEqual(events, [42, 65, failure, 'released'])
    strictEqual(events[2], failure)
  }
})

test('a first and a last display can share one reader with different stopping rules', () => {
  for (const [index, first] of firstSearches.entries()) {
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const source$ = cold('-a-b-c-|', values)
      const shared$ = source$.pipe(share())
      expectObservable(first(shared$, passes)).toBe('---(b|)', values)
      expectObservable(lastSearches[index](shared$, passes)).toBe('-------(c|)', values)
      expectSubscriptions(source$.subscriptions).toBe('^------!')
    })
  }
})

test('cancelling while receiving the first match detaches immediately and silently', () => {
  for (const search of firstSearches) {
    const scores = new Subject<number>()
    const events: unknown[] = []
    const subscription: Subscription = search(scores, passes).subscribe({
      next: score => {
        events.push(score)
        subscription.unsubscribe()
        events.push(scores.observed)
      },
      complete: () => events.push('complete')
    })
    scores.next(65)
    deepStrictEqual(events, [65, false])
  }
})

// Deliberate shortcut. Only the order of the two conditions changes.
const guardFirst: Search = (source$, matches) => withReceiver(source$, destination => {
  let index = 0
  let found = false
  return {
    next(value) {
      if (found || !matches(value, index++, source$)) return
      found = true
      destination.next(value)
      destination.complete()
    },
    complete: () => found ? destination.complete() : destination.error(new EmptyError())
  }
})

const duringDelivery = (search: Search, action: 'send' | 'throw' | 'finish'): unknown[] => {
  const scores = new Subject<number>()
  const events: unknown[] = []
  search(scores, score => {
    events.push('test ' + score)
    if (score === 90 && action === 'throw') throw failure
    return passes(score)
  }).subscribe({
    next: score => {
      events.push(score)
      if (score !== 65) return
      if (action === 'finish') scores.complete()
      else scores.next(90)
      events.push('returned')
    },
    error: (error: unknown) => events.push(error),
    complete: () => events.push('complete')
  })
  scores.next(65)
  strictEqual(scores.observed, false)
  return events
}

test('a nested pass reaches the predicate even though it cannot win', () => {
  for (const search of firstSearches) {
    deepStrictEqual(duringDelivery(search, 'send'), ['test 65', 65, 'test 90', 'returned', 'complete'])
  }
  deepStrictEqual(duringDelivery(guardFirst, 'send'), ['test 65', 65, 'returned', 'complete'])
})

test('checking found first changes a nested predicate failure into normal completion', () => {
  for (const search of firstSearches) {
    deepStrictEqual(duringDelivery(search, 'throw'), ['test 65', 65, 'test 90', failure, 'returned'])
  }
  deepStrictEqual(duringDelivery(guardFirst, 'throw'), ['test 65', 65, 'returned', 'complete'])
})

test('the match is already recorded when the source completes inside delivery', () => {
  for (const search of firstSearches) {
    deepStrictEqual(duringDelivery(search, 'finish'), ['test 65', 65, 'complete', 'returned'])
  }
})
