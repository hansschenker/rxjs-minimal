// MIN-10 · RxJS 7.8.2 · Run with node --test examples/verify-min-10.mts
import { deepStrictEqual, notStrictEqual, strictEqual } from 'node:assert/strict'
import { test } from 'node:test'
import {
  ReplaySubject, defer, mergeMap, of, share, shareReplay, take, type Observable
} from 'rxjs'
import { TestScheduler } from 'rxjs/testing'

// Level C adds configurable share and a fresh one-value replay connector.
const replayOne = <T,>(source$: Observable<T>, refCount: boolean): Observable<T> =>
  source$.pipe(share({
    connector: () => new ReplaySubject<T>(1),
    resetOnError: true,
    resetOnComplete: false,
    resetOnRefCountZero: refCount
  }))

// Native operators, subscriptions and instrumentation below belong to the test harness.
const clock = (): TestScheduler => new TestScheduler(
  (actual: unknown, expected: unknown): void => deepStrictEqual(actual, expected)
)

type Distribute = <T>(source$: Observable<T>) => Observable<T>
const independent: Distribute = source$ => source$.pipe(mergeMap(value => of(value)))
const live: Distribute = source$ => source$.pipe(share())
const resetOnCompletion: Distribute = <T,>(source$: Observable<T>) =>
  source$.pipe(share({ connector: () => new ReplaySubject<T>(1) }))

const replayPolicies = (refCount: boolean): readonly Distribute[] => [
  source$ => source$.pipe(shareReplay({ bufferSize: 1, refCount })),
  source$ => replayOne(source$, refCount)
]

const disconnect = replayPolicies(true)
const stayConnected: readonly Distribute[] = [
  ...replayPolicies(false),
  source$ => source$.pipe(shareReplay(1))
]
const allReplay = [...disconnect, ...stayConnected]

// Three observers subscribe at 0, 4 and 8. Each row predicts every source connection.
type Scenario = {
  name: string
  policies: readonly Distribute[]
  second: string
  third: string
  connections: string[]
}

const scenarios: readonly Scenario[] = [
  { name: 'one description can run three times', policies: [independent],
    second: '------a--b|', third: '----------a--b|', connections: ['^-----!', '----^-----!', '--------^-----!'] },
  { name: 'share joins a running source and resets on completion', policies: [live],
    second: '-----b|', third: '----------a--b|', connections: ['^-----!', '--------^-----!'] },
  { name: 'a replay connector alone still resets on completion', policies: [resetOnCompletion],
    second: '----ab|', third: '----------a--b|', connections: ['^-----!', '--------^-----!'] },
  { name: 'shareReplay retains the last value and completion', policies: allReplay,
    second: '----ab|', third: '--------(b|)', connections: ['^-----!'] }
]

for (const { name, policies, second, third, connections } of scenarios) {
  test(name, () => {
    for (const distribute of policies) {
      clock().run(({ cold, expectObservable, expectSubscriptions }) => {
        const source$ = cold<string>('--a--b|')
        const result$ = distribute(source$)
        expectObservable(result$).toBe('--a--b|')
        expectObservable(result$, '----^').toBe(second)
        expectObservable(result$, '--------^').toBe(third)
        expectSubscriptions(source$.subscriptions).toBe(connections)
      })
    }
  })
}

for (const refCount of [true, false]) {
  test('both observers leave before C with refCount ' + refCount, () => {
    for (const distribute of refCount ? disconnect : stayConnected) {
      clock().run(({ cold, expectObservable, expectSubscriptions }) => {
        const source$ = cold<string>('--a--b--c|')
        const result$ = distribute(source$)
        expectObservable(result$, '^---!').toBe('--a')
        expectObservable(result$, '---^--!').toBe('---a-b')
        expectObservable(result$, '----------^').toBe(refCount ? '------------a--b--c|' : '----------(c|)')
        expectSubscriptions(source$.subscriptions).toBe(refCount ? ['^-----!', '----------^--------!'] : '^--------!')
      })
    }
  })
}

test('a failure reaches both observers and a new observer starts afresh', () => {
  for (const distribute of allReplay) {
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const source$ = cold<string>('--a--#')
      const result$ = distribute(source$)
      expectObservable(result$).toBe('--a--#')
      expectObservable(result$, '---^').toBe('---a-#')
      expectObservable(result$, '--------^').toBe('----------a--#')
      expectSubscriptions(source$.subscriptions).toBe(['^----!', '--------^----!'])
    })
  }
})

test('empty completion is retained even without a value to replay', () => {
  for (const distribute of allReplay) {
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const source$ = cold<string>('--|')
      const result$ = distribute(source$)
      expectObservable(result$).toBe('--|')
      expectObservable(result$, '----^').toBe('----|')
      expectSubscriptions(source$.subscriptions).toBe('^-!')
    })
  }
})

test('moving take(1) across sharing changes which side observes completion', () => {
  for (const distribute of disconnect) {
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const first$ = cold<string>('--(a|)')
      const second$ = cold<string>('--(a|)')
      const takeBefore$ = distribute(first$.pipe(take(1)))
      const takeAfter$ = distribute(second$).pipe(take(1))

      expectObservable(takeBefore$).toBe('--(a|)')
      expectObservable(takeAfter$).toBe('--(a|)')
      expectObservable(takeBefore$, '----^').toBe('----(a|)')
      expectObservable(takeAfter$, '----^').toBe('------(a|)')
      expectSubscriptions(first$.subscriptions).toBe('^-!')
      expectSubscriptions(second$.subscriptions).toBe(['^-!', '----^-!'])
    })
  }
})

test('another observer can keep the connection open for completion during the same frame', () => {
  for (const distribute of disconnect) {
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const source$ = cold<string>('--(a|)')
      const shared$ = distribute(source$)
      expectObservable(shared$.pipe(take(1))).toBe('--(a|)')
      expectObservable(shared$, '-^').toBe('--(a|)')
      expectObservable(shared$, '----^').toBe('----(a|)')
      expectSubscriptions(source$.subscriptions).toBe('^-!')
    })
  }
})

test('a subscription inside A can join the execution that is delivering A', () => {
  type Reading = { name: string }
  for (const distribute of [independent, live, ...allReplay]) {
    let starts = 0
    const source$ = defer(() => {
      starts++
      return of({ name: 'A' }, { name: 'B' })
    })
    const result$ = distribute(source$)
    const first: Reading[] = []
    const second: Reading[] = []
    const events: string[] = []
    strictEqual(starts, 0)
    result$.subscribe(value => {
      first.push(value)
      events.push('first ' + value.name)
      if (value.name === 'A') {
        result$.subscribe(other => {
          second.push(other)
          events.push('second ' + other.name)
        })
        events.push('returned')
      }
    })
    if (distribute === independent) {
      strictEqual(starts, 2)
      deepStrictEqual(events, ['first A', 'second A', 'second B', 'returned', 'first B'])
      notStrictEqual(first[0], second[0])
    } else if (distribute === live) {
      strictEqual(starts, 1)
      deepStrictEqual(events, ['first A', 'returned', 'first B', 'second B'])
      strictEqual(first[1], second[0])
    } else {
      strictEqual(starts, 1)
      deepStrictEqual(events, ['first A', 'second A', 'returned', 'first B', 'second B'])
      strictEqual(first[0], second[0])
      strictEqual(first[1], second[1])
    }
  }
})

test('constructing a new shared workflow per subscriber gives each one its own connection', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const source$ = cold<string>('--a--b|')
    const perObserver$ = defer(() => replayOne(source$, true))
    expectObservable(perObserver$).toBe('--a--b|')
    expectObservable(perObserver$, '----^').toBe('------a--b|')
    expectSubscriptions(source$.subscriptions).toBe(['^-----!', '----^-----!'])
  })
})
