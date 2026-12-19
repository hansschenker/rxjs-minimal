import { deepStrictEqual } from 'node:assert/strict'
import { test } from 'node:test'
import {
  EMPTY, EmptyError, auditTime, catchError, combineLatestAll, concatMap, count,
  defaultIfEmpty, filter, first, map, max, mergeMap, min, observeOn, of,
  partition, sampleTime, shareReplay, skip, subscribeOn, take, throwError,
  throwIfEmpty, toArray, type Observable
} from 'rxjs'
import { TestScheduler } from 'rxjs/testing'

// Each experiment has its own clock. One dash is one virtual millisecond.
const clock = (): TestScheduler => new TestScheduler(
  (actual: unknown, expected: unknown): void => deepStrictEqual(actual, expected)
)

const passes = (score: number): boolean => score >= 60

test('first releases the source as soon as a score passes', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const scores$ = cold('-a-b-c-|', { a: 42, b: 65, c: 90 })
    const expanded$ = scores$.pipe(filter(passes), take(1), throwIfEmpty())

    expectObservable(scores$.pipe(first(passes))).toBe('---(b|)', { b: 65 })
    expectObservable(expanded$).toBe('---(b|)', { b: 65 })
    expectSubscriptions(scores$.subscriptions).toBe(['^--!', '^--!'])
  })
})

test('a missing match exposes the empty-result policy', () => {
  clock().run(({ cold, expectObservable }) => {
    const scores$ = cold('-a-b-|', { a: 42, b: 55 })
    const selected$ = scores$.pipe(filter(passes), take(1))

    // Compare the error type and frame. The two stacks come from different call sites.
    const identifyError = catchError((error: unknown) =>
      throwError(() => error instanceof EmptyError ? 'EmptyError' : error)
    )

    expectObservable(selected$).toBe('-----|')
    expectObservable(selected$.pipe(throwIfEmpty(), identifyError)).toBe('-----#', {}, 'EmptyError')
    expectObservable(scores$.pipe(first(passes), identifyError)).toBe('-----#', {}, 'EmptyError')
    expectObservable(selected$.pipe(defaultIfEmpty(0))).toBe('-----(z|)', { z: 0 })
    expectObservable(scores$.pipe(first(passes, 0))).toBe('-----(z|)', { z: 0 })
  })
})

test('concatMap and mergeMap with concurrency one queue the second subscription', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const requests$ = cold('-a-b---|')
    const work$ = cold<string>('--x|')
    const startWork = (): Observable<string> => work$

    expectObservable(requests$.pipe(concatMap(startWork))).toBe('---x--x|')
    expectObservable(requests$.pipe(mergeMap(startWork, 1))).toBe('---x--x|')
    expectSubscriptions(work$.subscriptions).toBe(['-^--!', '-^--!', '----^--!', '----^--!'])
  })
})

test('a periodic clock and a source-triggered timer disagree on the last value', () => {
  clock().run(({ cold, expectObservable }) => {
    const source$ = cold('---a-b---c|')

    expectObservable(source$.pipe(sampleTime(4))).toBe('----a---b-|')
    expectObservable(source$.pipe(auditTime(4))).toBe('-------b-----(c|)')
  })
})

test('the initial accumulator determines what an empty reduction can emit', () => {
  clock().run(({ cold, expectObservable }) => {
    const empty$ = cold<number>('---|')

    expectObservable(empty$.pipe(count())).toBe('---(z|)', { z: 0 })
    expectObservable(empty$.pipe(toArray())).toBe('---(a|)', { a: [] })
    expectObservable(empty$.pipe(min())).toBe('---|')
    expectObservable(empty$.pipe(max())).toBe('---|')
  })
})

test('partition creates two views with separate subscriptions', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const scores$ = cold('-a-b-|', { a: 42, b: 65 })
    const [passed$, failed$] = partition(scores$, passes)

    expectObservable(passed$).toBe('---b-|', { b: 65 })
    expectObservable(failed$).toBe('-a---|', { a: 42 })
    expectSubscriptions(scores$.subscriptions).toBe(['^----!', '^----!'])
  })
})

test('combineLatestAll waits for the outer source to complete', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const left$ = cold('-x--|')
    const right$ = cold('--y|')
    const sources$ = cold('a--b--|', { a: left$, b: right$ })

    expectObservable(sources$.pipe(combineLatestAll())).toBe('--------z-|', { z: ['x', 'y'] })
    expectSubscriptions(left$.subscriptions).toBe('------^---!')
    expectSubscriptions(right$.subscriptions).toBe('------^--!')
  })
})

test('shareReplay(1) stays connected across a gap and retains the completed result', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const source$ = cold('-a-b-c-|')
    const shared$ = source$.pipe(shareReplay(1))

    expectObservable(shared$, '^---!').toBe('-a-b')
    expectObservable(shared$, '--------^').toBe('--------(c|)')
    expectSubscriptions(source$.subscriptions).toBe('^------!')
  })
})

test('refCount true disconnects an active source when the last observer leaves', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const source$ = cold('-a-b-c-|')
    const shared$ = source$.pipe(shareReplay({ bufferSize: 1, refCount: true }))

    expectObservable(shared$, '^---!').toBe('-a-b')
    expectObservable(shared$, '--------^').toBe('---------a-b-c-|')
    expectSubscriptions(source$.subscriptions).toBe(['^---!', '--------^------!'])
  })
})

test('cancellation can prevent subscription or discard pending delivery', () => {
  const scheduler = clock()
  scheduler.run(({ cold, expectObservable, expectSubscriptions }) => {
    const source$ = cold('-a|')
    const cancel = '^--!'

    expectObservable(source$.pipe(subscribeOn(scheduler, 5)), cancel).toBe('')
    expectObservable(source$.pipe(observeOn(scheduler, 5)), cancel).toBe('')
    // Only observeOn reached the source. Its deliveries were still pending at cancellation.
    expectSubscriptions(source$.subscriptions).toBe('^-!')
  })
})

// Only the candidate expressions are restricted. The reference can use native operators.
test('mergeMap with singleton and empty inners reproduces map, filter and skip here', () => {
  clock().run(({ cold, expectObservable }) => {
    const scores$ = cold('-a-b-c-|', { a: 42, b: 65, c: 90 })
    const double = (score: number): number => score * 2
    const doubled = { a: 84, b: 130, c: 180 }
    const passing = { b: 65, c: 90 }

    expectObservable(scores$.pipe(map(double))).toBe('-a-b-c-|', doubled)
    expectObservable(scores$.pipe(mergeMap(x => of(double(x))))).toBe('-a-b-c-|', doubled)

    expectObservable(scores$.pipe(filter(passes))).toBe('---b-c-|', passing)
    expectObservable(scores$.pipe(mergeMap(x => passes(x) ? of(x) : EMPTY))).toBe('---b-c-|', passing)

    expectObservable(scores$.pipe(skip(1))).toBe('---b-c-|', passing)
    expectObservable(scores$.pipe(mergeMap((x, i) => i >= 1 ? of(x) : EMPTY))).toBe('---b-c-|', passing)
  })
})

const keepFirstValue = (value: string, index: number): Observable<string> => index === 0 ? of(value) : EMPTY

test('keeping only the first value leaves the source subscription open', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const source$ = cold<string>('--a--b---')
    const stopObserving = '--------!'

    expectObservable(source$.pipe(take(1)), stopObserving).toBe('--(a|)')
    expectObservable(source$.pipe(mergeMap(keepFirstValue)), stopObserving).toBe('--a')
    expectSubscriptions(source$.subscriptions).toBe(['^-!', '^-------!'])
  })
})

test('a later error is visible only to the candidate that stayed subscribed', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const source$ = cold<string>('--a--#')

    expectObservable(source$.pipe(take(1))).toBe('--(a|)')
    expectObservable(source$.pipe(mergeMap(keepFirstValue))).toBe('--a--#')
    expectSubscriptions(source$.subscriptions).toBe(['^-!', '^----!'])
  })
})
