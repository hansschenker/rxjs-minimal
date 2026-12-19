// MIN-15 · RxJS 7.8.2 · Run with node --test examples/verify-min-15.mts
import { deepStrictEqual, strictEqual } from 'node:assert/strict'
import { test } from 'node:test'
import {
  EMPTY, Observable, Subject, Subscriber, mergeMap, of, share, take,
  type Observer, type Subscription
} from 'rxjs'
import { TestScheduler } from 'rxjs/testing'

type Workflow = <T>(source$: Observable<T>) => Observable<T>
const native: Workflow = source$ => source$.pipe(take(1))
const selectOne: Workflow = source$ =>
  source$.pipe(mergeMap((value, index) => index === 0 ? of(value) : EMPTY))

// Build a receiver per subscription. Claim the first value before calling out.
const firstObserver = <T,>(destination: Subscriber<T>): Observer<T> => {
  let seen = false
  return {
    next(value) {
      if (seen) return
      seen = true
      destination.next(value)
      destination.complete()
    },
    error: (error: unknown) => destination.error(error),
    complete: () => destination.complete()
  }
}

// Implementation experiment. RxJS 7.8.2's deprecated Subscriber constructor
// lets us change just the order of connecting and registering the teardown.
const linkedFirst: Workflow = <T,>(source$: Observable<T>) =>
  new Observable<T>(destination => {
    const upstream = new Subscriber<T>(firstObserver(destination))
    destination.add(upstream)
    source$.subscribe(upstream)
  })

// Deliberately late. subscribe() can run the entire source before add() runs.
const linkedLast: Workflow = <T,>(source$: Observable<T>) =>
  new Observable<T>(destination => {
    const upstream = new Subscriber<T>(firstObserver(destination))
    source$.subscribe(upstream)
    destination.add(upstream)
  })

// The same late registration can hide in a one-line return.
const returnOnly: Workflow = <T,>(source$: Observable<T>) =>
  new Observable<T>(destination => source$.subscribe(firstObserver(destination)))

const clock = (): TestScheduler => new TestScheduler(
  (actual: unknown, expected: unknown): void => deepStrictEqual(actual, expected)
)

// Both adapters get the link in place before the first scheduled notification.
const cases = [
  { name: 'first score scheduled at frame zero', input: 'a--#', output: '(a|)', span: '(^!)' },
  { name: 'first score, then failure', input: '--a--#', output: '--(a|)', span: '^-!' },
  { name: 'empty completion', input: '--|', output: '--|', span: '^-!' },
  { name: 'failure before a score', input: '--#', output: '--#', span: '^-!' },
  { name: 'cancel before a score', input: '---a|', cancel: '--!', output: '', span: '^-!' }
]

for (const { name, input, output, cancel, span } of cases) {
  test('scheduled input hides the difference in registration order — ' + name, () => {
    for (const run of [native, linkedFirst, linkedLast, returnOnly]) {
      clock().run(({ cold, expectObservable, expectSubscriptions }) => {
        const scores$ = cold(input, { a: 65 })
        expectObservable(run(scores$), cancel).toBe(output, { a: 65 })
        expectSubscriptions(scores$.subscriptions).toBe(span)
      })
    }
  })
}

test('choosing one value alone leaves the source connected until the observer cancels', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const scores$ = cold('--a--b---', { a: 65, b: 90 })
    expectObservable(selectOne(scores$), '-------!').toBe('--a', { a: 65 })
    expectSubscriptions(scores$.subscriptions).toBe('^------!')
  })
})

// The source checks for cancellation between reads and stays open after the loop.
// One cleanup is registered before the loop. The other is returned afterwards.
const readSynchronously = (run: Workflow): string[] => {
  const events: string[] = []
  const scores$ = new Observable<number>(subscriber => {
    subscriber.add(() => events.push('registered cleanup'))
    for (const score of [65, 90, 42]) {
      if (subscriber.closed) break
      events.push('read ' + score)
      subscriber.next(score)
      events.push('closed ' + subscriber.closed)
    }
    events.push('return teardown')
    return () => events.push('returned cleanup')
  })
  const result$ = run(scores$)
  strictEqual(events.length, 0)
  const subscription = result$.subscribe({
    next: value => events.push('next ' + value),
    error: () => events.push('error'),
    complete: () => events.push('complete')
  })
  events.push('result closed ' + subscription.closed)
  subscription.unsubscribe()
  return events
}

test('registering first stops the synchronous reader before the second read', () => {
  for (const run of [native, linkedFirst]) {
    deepStrictEqual(readSynchronously(run), [
      'read 65', 'next 65', 'complete', 'registered cleanup', 'closed true',
      'return teardown', 'returned cleanup', 'result closed true'
    ])
  }
})

test('registering last completes the display but allows all three reads', () => {
  for (const run of [linkedLast, returnOnly]) {
    deepStrictEqual(readSynchronously(run), [
      'read 65', 'next 65', 'complete', 'closed false', 'read 90', 'closed false',
      'read 42', 'closed false', 'return teardown', 'registered cleanup',
      'returned cleanup', 'result closed true'
    ])
  }
})

test('selecting alone still needs explicit cleanup after all three reads', () => {
  deepStrictEqual(readSynchronously(selectOne), [
    'read 65', 'next 65', 'closed false', 'read 90', 'closed false',
    'read 42', 'closed false', 'return teardown', 'result closed false',
    'registered cleanup', 'returned cleanup'
  ])
})

test('each subscription can claim its own first object, even if it resembles completion', () => {
  const score = { kind: 'C' } as const
  for (const run of [native, linkedFirst]) {
    const result$ = run(of(score, score))
    for (let attempt = 0; attempt < 2; attempt++) {
      const seen: unknown[] = []
      result$.subscribe(value => seen.push(value))
      strictEqual(seen.length, 1)
      strictEqual(seen[0], score)
    }
  }
})

test('closing one branch leaves a shared reader connected for another display', () => {
  for (const run of [native, linkedFirst]) {
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const source$ = cold<string>('--a--b--|')
      const shared$ = source$.pipe(share())
      expectObservable(run(shared$)).toBe('--(a|)')
      expectObservable(shared$).toBe('--a--b--|')
      expectSubscriptions(source$.subscriptions).toBe('^-------!')
    })
  }
})

test('cancellation inside next suppresses completion and disconnects the live source', () => {
  for (const run of [native, linkedFirst]) {
    const scores = new Subject<number>()
    const events: string[] = []
    const subscription: Subscription = run(scores).subscribe({
      next: value => {
        events.push('next ' + value)
        subscription.unsubscribe()
        events.push(scores.observed ? 'connected' : 'disconnected')
      },
      complete: () => events.push('complete')
    })
    scores.next(65)
    deepStrictEqual(events, ['next 65', 'disconnected'])
  }
})

for (const action of ['next', 'error', 'complete'] as const) {
  test('during delivery, the source sends a nested ' + action, () => {
    for (const run of [native, linkedFirst]) {
      const scores = new Subject<number>()
      const failure = new Error('read failed')
      const events: unknown[] = []
      run(scores).subscribe({
        next: score => {
          events.push(score)
          if (score !== 65) return
          if (action === 'next') scores.next(90)
          if (action === 'error') scores.error(failure)
          if (action === 'complete') scores.complete()
          events.push('returned')
        },
        error: (error: unknown) => events.push(error),
        complete: () => events.push('complete')
      })
      scores.next(65)
      deepStrictEqual(events, action === 'next'
        ? [65, 'returned', 'complete']
        : [65, action === 'error' ? failure : 'complete', 'returned'])
      strictEqual(scores.observed, false)
    }
  })
}
