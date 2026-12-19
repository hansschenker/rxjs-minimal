// MIN-06 · RxJS 7.8.2 · Run with node --test examples/verify-min-06.mts
import { deepStrictEqual, strictEqual } from 'node:assert/strict'
import { test } from 'node:test'
import {
  EMPTY, Subject, dematerialize, finalize, materialize, mergeMap, of, share, take, tap,
  type Observable, type ObservableNotification, type Subscription
} from 'rxjs'
import { TestScheduler } from 'rxjs/testing'

// Candidate 1 adds dematerialize to the vocabulary from MIN-02.
const takeOne = <T,>(source$: Observable<T>): Observable<T> =>
  source$.pipe(
    mergeMap((value, index) =>
      index === 0
        ? of({ kind: 'N', value } as const, { kind: 'C' } as const)
        : EMPTY
    ),
    dematerialize()
  )

// Candidate 2 also admits source terminals as records, even during the first delivery.
const takeOneWithTerminals = <T,>(source$: Observable<T>, concurrent = Infinity): Observable<T> =>
  source$.pipe(
    materialize(),
    mergeMap((event, index): Observable<ObservableNotification<T>> => {
      if (event.kind !== 'N') return of(event)
      return index === 0 ? of(event, { kind: 'C' } as const) : EMPTY
    }, concurrent),
    dematerialize()
  )

// The reference and the test harness may use the full RxJS API.
type TakeOne = <T>(source$: Observable<T>) => Observable<T>
const native: TakeOne = source$ => source$.pipe(take(1))
const implementations: readonly TakeOne[] = [native, takeOne, takeOneWithTerminals]
const clock = (): TestScheduler => new TestScheduler(
  (actual: unknown, expected: unknown): void => deepStrictEqual(actual, expected)
)

// Each case checks all three implementations against independent notification and lifetime traces.
type Trace = {
  name: string
  input: string
  cancel?: string
  output: string
  subscription: string
}

const traces: readonly Trace[] = [
  { name: 'first value on an open source', input: '--a--b---', output: '--(a|)', subscription: '^-!' },
  { name: 'later error is out of scope', input: '--a--#', output: '--(a|)', subscription: '^-!' },
  { name: 'empty completion', input: '--|', output: '--|', subscription: '^-!' },
  { name: 'error before any value', input: '--#', output: '--#', subscription: '^-!' },
  { name: 'cancel before A', input: '----a|', cancel: '---!', output: '', subscription: '^--!' },
  { name: 'silent source until cancellation', input: '------', cancel: '-----!', output: '', subscription: '^----!' }
]

for (const { name, input, cancel, output, subscription } of traces) {
  test(name, () => {
    for (const run of implementations) {
      clock().run(({ cold, expectObservable, expectSubscriptions }) => {
        const source$ = cold<string>(input)
        expectObservable(run(source$), cancel).toBe(output)
        expectSubscriptions(source$.subscriptions).toBe(subscription)
      })
    }
  })
}

test('control case: selecting index zero alone lets the later error through', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const source$ = cold<string>('--a--#')
    const selected$ = source$.pipe(mergeMap((x, i) => i === 0 ? of(x) : EMPTY))

    expectObservable(selected$).toBe('--a--#')
    expectSubscriptions(source$.subscriptions).toBe('^----!')
  })
})

test('synchronous production stops at A and selection resets on every subscription', () => {
  for (const run of implementations) {
    const events: string[] = []
    const source$ = of('A', 'B').pipe(
      tap(value => events.push('source ' + value)),
      finalize(() => events.push('teardown'))
    )
    const result$ = run(source$)
    for (let i = 0; i < 2; i++) {
      result$.subscribe({
        next: value => events.push('next ' + value),
        complete: () => events.push('complete')
      })
    }
    const once = ['source A', 'next A', 'complete', 'teardown']
    deepStrictEqual(events, [...once, ...once])
  }
})

test('a completion-shaped payload is delivered unchanged as data', () => {
  const payload = { kind: 'C' } as const
  for (const run of implementations) {
    const events: unknown[] = []
    run(of(payload)).subscribe({
      next: value => events.push(value),
      complete: () => events.push('complete')
    })
    deepStrictEqual(events, [payload, 'complete'])
    strictEqual(events[0], payload)
  }
})

test('cancelling inside next prevents completion and releases the subscription once', () => {
  for (const run of implementations) {
    const source = new Subject<string>()
    const events: string[] = []
    const tracked$ = source.pipe(finalize(() => events.push('teardown')))
    const subscription: Subscription = run(tracked$).subscribe({
      next: value => {
        events.push(value)
        subscription.unsubscribe()
      },
      complete: () => events.push('complete')
    })
    source.next('A')
    source.next('B')
    deepStrictEqual(events, ['A', 'teardown'])
    strictEqual(subscription.closed, true)
  }
})

test('one observer finishing leaves another observer connected to a shared source', () => {
  for (const run of implementations) {
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const source$ = cold<string>('--a--b--|')
      const shared$ = source$.pipe(share())

      expectObservable(shared$).toBe('--a--b--|')
      expectObservable(run(shared$)).toBe('--(a|)')
      expectSubscriptions(source$.subscriptions).toBe('^-------!')
    })
  }
})

// A virtual frame alone cannot tell us which callback returned first.
type Feedback = 'next' | 'error' | 'complete'
const reenter = (run: TakeOne, feedback: Feedback): string[] => {
  const source = new Subject<string>()
  const events: string[] = []
  run(source).subscribe({
    next: value => {
      events.push('next ' + value)
      if (value !== 'A') return
      if (feedback === 'next') source.next('B')
      if (feedback === 'error') source.error('failure')
      if (feedback === 'complete') source.complete()
      events.push('back in next A')
    },
    error: error => events.push('error ' + error),
    complete: () => events.push('complete')
  })
  source.next('A')
  return events
}

test('the index guard suppresses a second value sent from inside next A', () => {
  for (const run of implementations) {
    deepStrictEqual(reenter(run, 'next'), ['next A', 'back in next A', 'complete'])
  }
})

test('an error sent from inside next A reaches the observer before next returns', () => {
  for (const run of implementations) {
    deepStrictEqual(reenter(run, 'error'), ['next A', 'error failure', 'back in next A'])
  }
})

test('counterexample: nested source completion changes the order of events', () => {
  deepStrictEqual(reenter(native, 'complete'), ['next A', 'complete', 'back in next A'])
  deepStrictEqual(reenter(takeOne, 'complete'), ['next A', 'back in next A', 'complete'])
  deepStrictEqual(reenter(takeOneWithTerminals, 'complete'), ['next A', 'complete', 'back in next A'])
})

test('queuing the terminal record delays nested completion and can hide a nested error', () => {
  const queued: TakeOne = source$ => takeOneWithTerminals(source$, 1)
  deepStrictEqual(reenter(queued, 'complete'), ['next A', 'back in next A', 'complete'])
  deepStrictEqual(reenter(queued, 'error'), ['next A', 'back in next A', 'complete'])
})

test('cancellation after nested source completion makes the order difference observable', () => {
  const completeThenCancel = (run: TakeOne): string[] => {
    const source = new Subject<string>()
    const events: string[] = []
    const tracked$ = source.pipe(finalize(() => events.push('teardown')))
    const subscription = run(tracked$).subscribe({
      next: value => {
        events.push('next ' + value)
        source.complete()
        events.push('back in next A')
        subscription.unsubscribe()
      },
      complete: () => events.push('complete')
    })
    source.next('A')
    strictEqual(subscription.closed, true)
    return events
  }

  const expected = ['next A', 'complete', 'teardown', 'back in next A']
  deepStrictEqual(completeThenCancel(native), expected)
  deepStrictEqual(completeThenCancel(takeOne), ['next A', 'teardown', 'back in next A'])
  deepStrictEqual(completeThenCancel(takeOneWithTerminals), expected)
})
