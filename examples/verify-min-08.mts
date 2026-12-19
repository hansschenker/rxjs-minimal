// MIN-08 · RxJS 7.8.2 · Run with node --test examples/verify-min-08.mts
import { deepStrictEqual, strictEqual } from 'node:assert/strict'
import { test } from 'node:test'
import {
  EMPTY, Subject, combineLatest, defer, finalize, mergeMap, of, scan, throwError,
  withLatestFrom, zip, type Observable
} from 'rxjs'
import { TestScheduler } from 'rxjs/testing'

// Level C. Each input updates just its own slot. The first update is the initial state.
type Latest<A, B> = { left: A } | { right: B } | { left: A, right: B }

const latestWithScan = <A, B>(left$: Observable<A>, right$: Observable<B>): Observable<[A, B]> => {
  const a$ = left$.pipe(mergeMap(left => of({ left })))
  const b$ = right$.pipe(mergeMap(right => of({ right })))
  return of(a$, b$).pipe(
    mergeMap(branch$ => branch$),
    scan<Latest<A, B>>((state, update) => ({ ...state, ...update })),
    mergeMap(state => 'left' in state && 'right' in state
      ? of<[A, B]>([state.left, state.right])
      : EMPTY)
  )
}

// The reference and test harness can use the full API.
const nativeLatest = <A, B>(a$: Observable<A>, b$: Observable<B>): Observable<[A, B]> =>
  combineLatest([a$, b$])
const clock = (): TestScheduler => new TestScheduler(
  (actual: unknown, expected: unknown): void => deepStrictEqual(actual, expected)
)

const policies = [
  { name: 'zip', run: (a$: Observable<string>, b$: Observable<string>) => zip(a$, b$),
    output: '----p-q---(r|)', rates: '^---------!', sync: ['orders', 'rates', 'ax', 'by', 'complete'] },
  { name: 'combineLatest', run: nativeLatest,
    output: '----s-qt--r-|', rates: '^-----------!', sync: ['orders', 'rates', 'bx', 'by', 'complete'] },
  { name: 'tagged inputs and scan', run: latestWithScan,
    output: '----s-qt--r-|', rates: '^-----------!', sync: ['orders', 'rates', 'bx', 'by', 'complete'] },
  { name: 'withLatestFrom', run: (a$: Observable<string>, b$: Observable<string>) => a$.pipe(withLatestFrom(b$)),
    output: '-------t|', rates: '^-------!', sync: ['rates', 'orders', 'ay', 'by', 'complete'] }
]

for (const policy of policies) {
  test(`${policy.name} pairs orders and rates according to its policy`, () => {
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const orders$ = cold<string>('-a-b---c|')
      const rates$ = cold<string>('----x-y---z-|')
      const pairs = { p: ['a', 'x'], q: ['b', 'y'], r: ['c', 'z'], s: ['b', 'x'], t: ['c', 'y'] }
      expectObservable(policy.run(orders$, rates$)).toBe(policy.output, pairs)
      expectSubscriptions(orders$.subscriptions).toBe('^-------!')
      expectSubscriptions(rates$.subscriptions).toBe(policy.rates)
    })
  })
}

test('synchronous inputs expose the order in which the two subscriptions begin', () => {
  for (const policy of policies) {
    const log: string[] = []
    const orders$ = defer(() => {
      log.push('orders')
      return of('a', 'b')
    })
    const rates$ = defer(() => {
      log.push('rates')
      return of('x', 'y')
    })
    policy.run(orders$, rates$).subscribe({
      next: pair => log.push(pair.join('')),
      complete: () => log.push('complete')
    })
    deepStrictEqual(log, policy.sync, policy.name)
  }
})

test('nesting the rates inside each order starts two independent rate sequences', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const orders$ = cold('-a---b|')
    const rates$ = cold('-x-y|')
    const nested$ = orders$.pipe(mergeMap(order =>
      rates$.pipe(mergeMap(rate => of([order, rate])))
    ))
    expectObservable(nested$).toBe('--p-q-r-s|', {
      p: ['a', 'x'], q: ['a', 'y'], r: ['b', 'x'], s: ['b', 'y']
    })
    expectSubscriptions(orders$.subscriptions).toBe('^-----!')
    expectSubscriptions(rates$.subscriptions).toBe(['-^---!', '-----^---!'])
  })
})

test('identical merged readings require different pairs when their origins change', () => {
  const pairs = { p: ['b', 'c'], q: ['a', 'b'], r: ['c', 'b'] }
  for (const { left, right, expected } of [
    { left: '-a-b--|', right: '-----c|', expected: '-----p|' },
    { left: '-a---c|', right: '---b--|', expected: '---q-r|' }
  ]) {
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const left$ = cold<string>(left)
      const right$ = cold<string>(right)
      const merged$ = of(left$, right$).pipe(mergeMap(branch$ => branch$))
      expectObservable(merged$).toBe('-a-b-c|')
      expectObservable(nativeLatest(left$, right$)).toBe(expected, pairs)
      expectObservable(latestWithScan(left$, right$)).toBe(expected, pairs)
      // Three independent workflows, each with one connection per input.
      expectSubscriptions(left$.subscriptions).toBe(['^-----!', '^-----!', '^-----!'])
      expectSubscriptions(right$.subscriptions).toBe(['^-----!', '^-----!', '^-----!'])
    })
  }
})

test('an empty source prevents a pair, yet the other source still controls when both have finished', () => {
  for (const latest of [nativeLatest, latestWithScan]) {
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const empty$ = cold('--|')
      const finite$ = cold('---x-|')
      const open$ = cold('---x---')
      expectObservable(latest(empty$, finite$)).toBe('-----|')
      expectObservable(latest(empty$, open$), '------!').toBe('------')
      expectSubscriptions(empty$.subscriptions).toBe(['^-!', '^-!'])
      expectSubscriptions(finite$.subscriptions).toBe('^----!')
      expectSubscriptions(open$.subscriptions).toBe('^-----!')
    })
  }
})

test('undefined and null fill slots, and equal updates still trigger pairs', () => {
  for (const latest of [nativeLatest, latestWithScan]) {
    clock().run(({ cold, expectObservable }) => {
      const left$ = cold('---u-u|', { u: undefined })
      const right$ = cold('-n|', { n: null })
      expectObservable(latest(left$, right$)).toBe('---p-p|', { p: [undefined, null] })
    })
  }
})

test('an error from either active input stops both connections immediately', () => {
  for (const latest of [nativeLatest, latestWithScan]) {
    for (const leftFails of [true, false]) {
      clock().run(({ cold, expectObservable, expectSubscriptions }) => {
        const failure = new Error('offline')
        const a$ = cold(leftFails ? '-a--#' : '-a----b|', undefined, failure)
        const b$ = cold(leftFails ? '--x---y|' : '--x-#', undefined, failure)
        expectObservable(latest(a$, b$)).toBe('--p-#', { p: ['a', 'x'] }, failure)
        expectSubscriptions(a$.subscriptions).toBe('^---!')
        expectSubscriptions(b$.subscriptions).toBe('^---!')
      })
    }
  }
})

test('two observers of live inputs have separate slots and can cancel independently', () => {
  for (const latest of [nativeLatest, latestWithScan]) {
    clock().run(({ hot, expectObservable, expectSubscriptions }) => {
      const a$ = hot('-a---b--c--|')
      const b$ = hot('---x---y--|')
      const result$ = latest(a$, b$)
      const pairs = { p: ['a', 'x'], q: ['b', 'x'], r: ['b', 'y'], s: ['c', 'y'] }
      expectObservable(result$, '------!').toBe('---p-q', pairs)
      expectObservable(result$, '--^').toBe('-----q-rs--|', pairs)
      expectSubscriptions(a$.subscriptions).toBe(['^-----!', '--^--------!'])
      expectSubscriptions(b$.subscriptions).toBe(['^-----!', '--^-------!'])
    })
  }
})

test('a nested input sees the stored object even if the observer edits the delivered pair', () => {
  for (const latest of [nativeLatest, latestWithScan]) {
    const a = new Subject<object>()
    const b = new Subject<number>()
    const original = Object.freeze({})
    const seen: [object, number][] = []
    const sub = latest(a, b).subscribe(pair => {
      seen.push(pair)
      if (seen.length === 1) {
        pair[0] = {}
        b.next(2)
      }
    })
    b.next(1)
    a.next(original)
    strictEqual(seen.length, 2)
    strictEqual(seen[1][0], original)
    strictEqual(seen[1][1], 2)
    sub.unsubscribe()
  }
})

// Counterexamples. Matching virtual frames can hide differences within one turn.
test('only the native version enters the second factory after a synchronous first error', () => {
  for (const latest of [nativeLatest, latestWithScan]) {
    const log: string[] = []
    const first$ = throwError(() => 'failure')
    const second$ = defer(() => {
      log.push('start second')
      return EMPTY.pipe(finalize(() => log.push('release second')))
    })
    latest(first$, second$).subscribe({ error: error => log.push(error) })
    deepStrictEqual(log, latest === nativeLatest
      ? ['failure', 'start second', 'release second']
      : ['failure'])
  }
})

test('the final source teardown and downstream completion can trade places', () => {
  for (const latest of [nativeLatest, latestWithScan]) {
    const log: string[] = []
    const a = new Subject<string>()
    const b = new Subject<string>()
    latest(a, b.pipe(finalize(() => log.push('release B')))).subscribe({
      next: pair => log.push(pair.join('')),
      complete: () => log.push('complete')
    })
    a.next('a')
    a.complete()
    b.next('x')
    b.complete()
    deepStrictEqual(log, latest === nativeLatest
      ? ['ax', 'complete', 'release B']
      : ['ax', 'release B', 'complete'])
  }
})
