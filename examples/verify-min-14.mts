// MIN-14 · RxJS 7.8.2 · Run with node --test examples/verify-min-14.mts
import { deepStrictEqual, ok, strictEqual } from 'node:assert/strict'
import { test } from 'node:test'
import {
  EMPTY, Subject, defer, finalize, map, of, share,
  type Observable, type OperatorFunction, type Subscriber, type TeardownLogic
} from 'rxjs'
import { TestScheduler } from 'rxjs/testing'

const clock = (): TestScheduler => new TestScheduler(
  (actual: unknown, expected: unknown): void => deepStrictEqual(actual, expected)
)

const passes = (score: number): boolean => score >= 60
const label = (passed: boolean): string => passed ? 'pass' : 'retry'

// Version-specific probe. Delegate to the real map initializer without changing
// any Observable or prototype. These deprecated internals stay in this test.
const traceMap = <A, B>(
  events: string[], name: string, project: (value: A) => B
): OperatorFunction<A, B> => source$ => {
  const mapped$ = source$.pipe(map(value => {
    events.push(name + ' received ' + String(value))
    return project(value)
  }))
  strictEqual(mapped$.source, source$)
  const initializer = mapped$.operator
  ok(initializer)
  return source$.lift<B>({
    call(destination: Subscriber<B>, input$: Observable<A>): TeardownLogic {
      events.push('connect ' + name)
      return initializer.call(destination, input$)
    }
  })
}

test('the last map connects first on each subscription and projects last for each score', () => {
  const events: string[] = []
  const scores$ = defer(() => {
    events.push('open source')
    return of(65, 42).pipe(finalize(() => events.push('release source')))
  })
  const labels$ = scores$.pipe(
    traceMap(events, 'passes', passes),
    traceMap(events, 'label', label)
  )
  strictEqual(events.length, 0)
  for (let run = 0; run < 2; run++) {
    events.length = 0
    labels$.subscribe({
      next: value => events.push('show ' + value),
      complete: () => events.push('complete')
    })
    deepStrictEqual(events, [
      'connect label', 'connect passes', 'open source',
      'passes received 65', 'label received true', 'show pass',
      'passes received 42', 'label received false', 'show retry',
      'complete', 'release source'
    ])
  }
})

test('both maps connect even when neither projection runs', () => {
  const events: string[] = []
  const scores$: Observable<number> = EMPTY
  scores$.pipe(traceMap(events, 'passes', passes), traceMap(events, 'label', label))
    .subscribe({ complete: () => events.push('complete') })
  deepStrictEqual(events, ['connect label', 'connect passes', 'complete'])
})

test('a source failure crosses both maps at its original time', () => {
  const failure = new Error('score missing')
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const scores$ = cold('--a--#', { a: 65 }, failure)
    const labels$ = scores$.pipe(map(passes), map(label))
    expectObservable(labels$).toBe('--p--#', { p: 'pass' }, failure)
    expectSubscriptions(scores$.subscriptions).toBe('^----!')
  })
})

for (const stage of ['passes', 'label']) {
  test('a throw in ' + stage + ' ends delivery and releases the source at 3 ms', () => {
    const failure = new Error(stage)
    const calls: string[] = []
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const scores$ = cold('-a-b-a-|', { a: 65, b: 42 })
      const labels$ = scores$.pipe(
        map(score => {
          calls.push('passes')
          if (score === 42 && stage === 'passes') throw failure
          return passes(score)
        }),
        map(passed => {
          calls.push('label')
          if (!passed && stage === 'label') throw failure
          return label(passed)
        })
      )
      expectObservable(labels$).toBe('-p-#', { p: 'pass' }, failure)
      expectSubscriptions(scores$.subscriptions).toBe('^--!')
    })
    deepStrictEqual(calls, stage === 'passes'
      ? ['passes', 'label', 'passes']
      : ['passes', 'label', 'passes', 'label'])
  })
}

test('the display can cancel silently between two readings', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const scores$ = cold('-a-b-|', { a: 65, b: 42 })
    const labels$ = scores$.pipe(map(passes), map(label))
    expectObservable(labels$, '--!').toBe('-p', { p: 'pass' })
    expectSubscriptions(scores$.subscriptions).toBe('^-!')
  })
})

test('a late display starts a new map index only on its side of share', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const scores$ = cold('-a-b-|', { a: 65, b: 42 })
    const labels$ = scores$.pipe(
      map((score, i) => label(passes(score)) + ' ' + i),
      share(),
      map((result, j) => result + '/' + j)
    )
    expectObservable(labels$).toBe('-p-r-|', { p: 'pass 0/0', r: 'retry 1/1' })
    expectObservable(labels$, '--^').toBe('---r-|', { r: 'retry 1/0' })
    expectSubscriptions(scores$.subscriptions).toBe('^----!')
  })
})

test('a nested score distinguishes two map indices from one reused index', () => {
  const run = (fused: boolean, nested: boolean): string[] => {
    const scores = new Subject<number>()
    const assess = (score: number, i: number): string => {
      if (nested && score === 65) scores.next(90)
      return score + ' ' + i
    }
    const display = (result: string, j: number): string => result + '/' + j
    const labels$ = fused
      ? scores.pipe(map((score, i) => display(assess(score, i), i)))
      : scores.pipe(map(assess), map(display))
    const seen: string[] = []
    labels$.subscribe(value => seen.push(value))
    scores.next(65)
    if (!nested) scores.next(90)
    scores.complete()
    return seen
  }

  for (const fused of [false, true]) {
    deepStrictEqual(run(fused, false), ['65 0/0', '90 1/1'])
  }
  deepStrictEqual(run(false, true), ['90 1/0', '65 0/1'])
  deepStrictEqual(run(true, true), ['90 1/1', '65 0/0'])
})
