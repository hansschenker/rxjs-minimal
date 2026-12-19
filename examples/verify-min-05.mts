// MIN-05 · RxJS 7.8.2 · Run with node --test examples/verify-min-05.mts
import { deepStrictEqual, strictEqual } from 'node:assert/strict'
import { test } from 'node:test'
import {
  EMPTY, Subject, mergeMap, of, pairwise, reduce, scan, share, shareReplay,
  type Observable
} from 'rxjs'
import { TestScheduler } from 'rxjs/testing'

// Level A. Every input leaves its original index as a marker.
// Each true adds one extra token before its marker.
const countWithIndices = (flags$: Observable<boolean>): Observable<number> =>
  flags$.pipe(
    mergeMap((flag, i) => flag ? of(null, i) : of(i)),
    mergeMap((marker, j) => marker === null ? EMPTY : of(j - marker))
  )

// Level C. Store the current input separately from the pair exposed to the observer.
type History<T> = { current: T, pair?: [T, T] } | null
const pairsWithScan = <T,>(source$: Observable<T>): Observable<[T, T]> =>
  source$.pipe(
    scan<T, History<T>>((last, current) =>
      last === null ? { current } : { current, pair: [last.current, current] }, null),
    mergeMap(step => step?.pair ? of(step.pair) : EMPTY)
  )

// The reference and test harness can use the full API.
const countWithScan = (flags$: Observable<boolean>): Observable<number> =>
  flags$.pipe(scan((count, flag) => count + Number(flag), 0))
const nativePairs = <T,>(source$: Observable<T>): Observable<[T, T]> => source$.pipe(pairwise())
const clock = (): TestScheduler => new TestScheduler(
  (actual: unknown, expected: unknown): void => deepStrictEqual(actual, expected)
)

test('the same second flag and input index can require two different totals', () => {
  for (const count of [countWithIndices, countWithScan]) {
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const flags = { t: true, f: false }
      const left$ = cold('-t-f-|', flags)
      const right$ = cold('-f-f-|', flags)
      expectObservable(count(left$)).toBe('-a-a-|', { a: 1 })
      expectObservable(count(right$)).toBe('-z-z-|', { z: 0 })
      expectSubscriptions(left$.subscriptions).toBe('^----!')
      expectSubscriptions(right$.subscriptions).toBe('^----!')
    })
  }
})

test('check every Boolean sequence of length 0 through 8 against its prefix counts', () => {
  for (let length = 0; length <= 8; length++) {
    for (let bits = 0; bits < 2 ** length; bits++) {
      const flags = Array.from({ length }, (_, i) => Boolean(bits & (1 << i)))
      const expected = flags.map((_, i) => flags.slice(0, i + 1).filter(Boolean).length)
      for (const count of [countWithIndices, countWithScan]) {
        const actual: number[] = []
        let completed = false
        count(of(...flags)).subscribe({
          next: total => actual.push(total),
          complete: () => { completed = true }
        })
        deepStrictEqual(actual, expected, JSON.stringify(flags))
        strictEqual(completed, true)
      }
    }
  }
})

test('overlapping subscriptions have independent counts and cancellation releases just one', () => {
  for (const count of [countWithIndices, countWithScan]) {
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const flags$ = cold('-t-f-t-t-|', { t: true, f: false })
      const result$ = count(flags$)
      const totals = { a: 1, b: 2, c: 3 }
      expectObservable(result$, '------!').toBe('-a-a-b', totals)
      expectObservable(result$, '--^').toBe('---a-a-b-c-|', totals)
      expectSubscriptions(flags$.subscriptions).toBe(['^-----!', '--^--------!'])
    })
  }
})

test('a source failure ends the running count at the same instant', () => {
  for (const count of [countWithIndices, countWithScan]) {
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const flags$ = cold('-t-t-#', { t: true })
      expectObservable(count(flags$)).toBe('-a-b-#', { a: 1, b: 2 })
      expectSubscriptions(flags$.subscriptions).toBe('^----!')
    })
  }
})

test('the pair contains the original references before the live source completes', () => {
  for (const pairs of [nativePairs, pairsWithScan]) {
    const source = new Subject<object>()
    const results: [object, object][] = []
    const subscription = pairs(source).subscribe(pair => results.push(pair))
    const a = Object.freeze({})
    const b = Object.freeze({})
    source.next(a)
    strictEqual(results.length, 0)
    source.next(b)
    strictEqual(results.length, 1)
    strictEqual(results[0][0], a)
    strictEqual(results[0][1], b)
    strictEqual(subscription.closed, false)
    subscription.unsubscribe()
    strictEqual(source.observed, false)
  }
})

test('pairwise starts at the second input and keeps undefined as data', () => {
  for (const pairs of [nativePairs, pairsWithScan]) {
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const source$ = cold('-a-u-b-#', { a: 'A', u: undefined, b: 'B' })
      expectObservable(pairs(source$)).toBe('---p-q-#', { p: ['A', undefined], q: [undefined, 'B'] })
      expectSubscriptions(source$.subscriptions).toBe('^------!')
    })
  }
})

test('zero or one input produces no pair, including after resubscription', () => {
  for (const pairs of [nativePairs, pairsWithScan]) {
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const single$ = cold('-a-|')
      const result$ = pairs(single$)
      expectObservable(pairs(cold('--|'))).toBe('--|')
      expectObservable(result$).toBe('---|')
      expectObservable(result$, '-----^').toBe('--------|')
      expectSubscriptions(single$.subscriptions).toBe(['^--!', '-----^--!'])
    })
  }
})

test('the next pair uses B even if the observer edits the first pair and sends C immediately', () => {
  for (const pairs of [nativePairs, pairsWithScan]) {
    const source = new Subject<string>()
    const events: string[] = []
    pairs(source).subscribe({
      next: pair => {
        events.push(pair.join(''))
        if (events.length === 1) {
          pair[1] = 'changed'
          source.next('C')
        }
      },
      complete: () => events.push('complete')
    })
    source.next('A')
    source.next('B')
    source.complete()
    deepStrictEqual(events, ['AB', 'BC', 'complete'])
  }
})

const add = (sum: number, value: number): number => sum + value

test('scan and reduce use different moments to publish the same accumulated state', () => {
  clock().run(({ cold, expectObservable }) => {
    const input$ = cold('-a-b-|', { a: 10, b: 20 })
    const empty$ = cold<number>('-----|')
    const failed$ = cold('-a-b-#', { a: 10, b: 20 })
    const totals = { x: 10, y: 30, z: 0 }
    expectObservable(input$.pipe(scan(add, 0))).toBe('-x-y-|', totals)
    expectObservable(input$.pipe(reduce(add, 0))).toBe('-----(y|)', totals)
    expectObservable(empty$.pipe(scan(add, 0))).toBe('-----|')
    expectObservable(empty$.pipe(reduce(add, 0))).toBe('-----(z|)', totals)
    expectObservable(failed$.pipe(scan(add, 0))).toBe('-x-y-#', totals)
    expectObservable(failed$.pipe(reduce(add, 0))).toBe('-----#')
  })
})

test('sharing the input, sharing the sum and replaying the sum give different late views', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const values = { a: 10, b: 20, c: 30 }
    const totals = { x: 10, y: 30, z: 60, p: 20, q: 50 }
    const perObserver$ = cold('-a-b-c-|', values)
    const shared$ = cold('-a-b-c-|', values)
    const replayed$ = cold('-a-b-c-|', values)
    const separateSums$ = perObserver$.pipe(share(), scan(add, 0))
    const singleSum$ = shared$.pipe(scan(add, 0), share())
    const latestSum$ = replayed$.pipe(scan(add, 0), shareReplay({ bufferSize: 1, refCount: true }))

    for (const result$ of [separateSums$, singleSum$, latestSum$]) {
      expectObservable(result$).toBe('-x-y-z-|', totals)
    }
    expectObservable(separateSums$, '--^').toBe('---p-q-|', totals)
    expectObservable(singleSum$, '--^').toBe('---y-z-|', totals)
    expectObservable(latestSum$, '--^').toBe('--xy-z-|', totals)
    for (const source$ of [perObserver$, shared$, replayed$]) {
      expectSubscriptions(source$.subscriptions).toBe('^------!')
    }
  })
})
