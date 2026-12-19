// MIN-09 · RxJS 7.8.2 · Run with node --test examples/verify-min-09.mts
import { deepStrictEqual } from 'node:assert/strict'
import { test } from 'node:test'
import {
  EMPTY, Subject, catchError, defer, dematerialize, endWith, finalize, materialize, mergeMap,
  of, throwError, type Observable
} from 'rxjs'
import { TestScheduler } from 'rxjs/testing'

// Level B. Start the next subscription only after normal completion of the first.
const followWith = <T, U>(source$: Observable<T>, next$: Observable<U>): Observable<T | U> =>
  of(source$, next$).pipe(mergeMap(inner$ => inner$, 1))

// Level C adds materialize. Each candidate targets a fixed replacement.
type Recover = <T>(source$: Observable<T>, fallback$: Observable<T>) => Observable<T>

const recoverImmediately: Recover = (source$, fallback$) =>
  source$.pipe(
    materialize(),
    mergeMap(event => {
      if (event.kind === 'N') return of(event.value)
      return event.kind === 'E' ? fallback$ : EMPTY
    })
  )

// Carry one bit of information across the subscription boundary.
// Only an error record can create a gap between the two indices.
const recoverAfterRelease: Recover = (source$, fallback$) =>
  followWith(source$.pipe(materialize()), of({ kind: 'R' } as const)).pipe(
    mergeMap((event, i) => event.kind === 'E' ? EMPTY : of({ event, i })),
    mergeMap(({ event, i }, j) => {
      if (event.kind === 'N') return of(event.value)
      return event.kind === 'R' && i !== j ? fallback$ : EMPTY
    })
  )

// Add dematerialize. Normal completion now closes the result before R can arrive.
// Only an error in the original source is suppressed. A backup error is forwarded.
const recoverWithTerminals: Recover = (source$, fallback$) =>
  followWith(source$.pipe(materialize()), of({ kind: 'R' } as const)).pipe(
    mergeMap(event => {
      if (event.kind === 'E') return EMPTY
      return event.kind === 'R' ? fallback$.pipe(materialize()) : of(event)
    }),
    dematerialize()
  )

// Native operators and instrumentation belong to the test harness.
const native: Recover = (source$, fallback$) => source$.pipe(catchError(() => fallback$))
const recoveries: readonly Recover[] = [native, recoverImmediately, recoverAfterRelease, recoverWithTerminals]
const clock = (): TestScheduler => new TestScheduler(
  (actual: unknown, expected: unknown): void => deepStrictEqual(actual, expected)
)

const endings = [
  { name: 'completion', input: '--a--|', output: '--a--(z|)', subscription: '^----!' },
  { name: 'empty completion', input: '--|', output: '--(z|)', subscription: '^-!' },
  { name: 'error', input: '--a--#', output: '--a--#', subscription: '^----!' },
  { name: 'cancellation', input: '--a--|', cancel: '----!', output: '--a', subscription: '^---!' }
]

for (const { name, input, cancel, output, subscription } of endings) {
  test('endWith and a queue of two sources agree on ' + name, () => {
    for (const append of [
      (source$: Observable<string>) => source$.pipe(endWith('z')),
      (source$: Observable<string>) => followWith(source$, of('z'))
    ]) {
      clock().run(({ cold, expectObservable, expectSubscriptions }) => {
        const source$ = cold<string>(input)
        expectObservable(append(source$), cancel).toBe(output)
        expectSubscriptions(source$.subscriptions).toBe(subscription)
      })
    }
  })
}

type Trace = {
  name: string
  input: string
  fallback: string
  cancel?: string
  output: string
  original: string
  replacement?: string
}

const traces: readonly Trace[] = [
  { name: 'completion skips the fallback', input: '--a--|', fallback: '--b|',
    output: '--a--|', original: '^----!' },
  { name: 'empty completion skips the fallback', input: '--|', fallback: '--b|',
    output: '--|', original: '^-!' },
  { name: 'a failure before any reading starts the fallback', input: '--#', fallback: '--b|',
    output: '----b|', original: '^-!', replacement: '--^--!' },
  { name: 'the clock for B starts at failure', input: '--a--#', fallback: '--b|',
    output: '--a----b|', original: '^----!', replacement: '-----^--!' },
  { name: 'an empty fallback completes at failure', input: '--a--#', fallback: '|',
    output: '--a--|', original: '^----!', replacement: '-----(^!)' },
  { name: 'a failing fallback passes its own error onward', input: '--a--#', fallback: '-b-#',
    output: '--a---b-#', original: '^----!', replacement: '-----^--!' },
  { name: 'cancel before failure', input: '--a--#', fallback: '--b|', cancel: '----!',
    output: '--a', original: '^---!' },
  { name: 'cancel while waiting for B', input: '--a--#', fallback: '--b|', cancel: '------!',
    output: '--a', original: '^----!', replacement: '-----^!' }
]

for (const { name, input, fallback, cancel, output, original, replacement } of traces) {
  test(name, () => {
    for (const recover of recoveries) {
      clock().run(({ cold, expectObservable, expectSubscriptions }) => {
        const source$ = cold(input, { a: 'A' }, 'source failure')
        const fallback$ = cold(fallback, { b: 'B' }, 'fallback failure')
        expectObservable(recover(source$, fallback$), cancel).toBe(output, { a: 'A', b: 'B' }, 'fallback failure')
        expectSubscriptions(source$.subscriptions).toBe(original)
        expectSubscriptions(fallback$.subscriptions).toBe(replacement ?? [])
      })
    }
  })
}

test('payloads shaped like an error or the release marker stay ordinary values', () => {
  for (const recover of recoveries) {
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const values = { x: { kind: 'E' }, y: { kind: 'R' } }
      const source$ = cold('-x-y-|', values)
      const fallback$ = cold('-x|', values)
      expectObservable(recover(source$, fallback$)).toBe('-x-y-|', values)
      expectSubscriptions(fallback$.subscriptions).toBe([])
    })
  }
})

test('two observers start separate source subscriptions and only one reaches recovery', () => {
  for (const recover of recoveries) {
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const source$ = cold<string>('-a-#')
      const fallback$ = cold<string>('--b|')
      const result$ = recover(source$, fallback$)
      expectObservable(result$).toBe('-a---b|')
      expectObservable(result$, '--^-!').toBe('---a')
      expectSubscriptions(source$.subscriptions).toBe(['^--!', '--^-!'])
      expectSubscriptions(fallback$.subscriptions).toBe('---^--!')
    })
  }
})

// One virtual frame can contain several distinct steps.
type Failure = 'during subscription' | 'after subscription' | 'inside next'
const traceOrder = (recover: Recover, when: Failure): string[] => {
  const events: string[] = []
  const live = new Subject<string>()
  const input$: Observable<string> = when === 'during subscription' ? throwError(() => 'failure') : live
  const source$ = input$.pipe(finalize(() => events.push('release')))
  const fallback$ = defer(() => {
    events.push('open')
    return of('B')
  })
  recover(source$, fallback$).subscribe({
    next: value => {
      events.push(value)
      if (value === 'A') {
        live.error('failure')
        events.push('back in A')
      }
    },
    complete: () => events.push('complete')
  })
  if (when === 'after subscription') live.error('failure')
  if (when === 'inside next') live.next('A')
  return events
}

for (const when of ['during subscription', 'after subscription'] as const) {
  test('failure ' + when + ' reveals the order of release and replacement', () => {
    const expected = ['release', 'open', 'B', 'complete']
    deepStrictEqual(traceOrder(native, when), expected)
    deepStrictEqual(traceOrder(recoverImmediately, when), ['open', 'B', 'complete', 'release'])
    deepStrictEqual(traceOrder(recoverAfterRelease, when), expected)
    deepStrictEqual(traceOrder(recoverWithTerminals, when), expected)
  })
}

test('a fallback that needs the same resource can fail when opened too soon', () => {
  const useResource = (recover: Recover): string[] => {
    let busy = true
    const events: string[] = []
    const input$ = throwError(() => 'failure').pipe(finalize(() => { busy = false }))
    const fallback$ = defer(() => busy ? throwError(() => 'busy') : of('B'))
    recover(input$, fallback$).subscribe({
      next: value => events.push(value),
      error: error => events.push(error),
      complete: () => events.push('complete')
    })
    return events
  }
  deepStrictEqual(useResource(native), ['B', 'complete'])
  deepStrictEqual(useResource(recoverImmediately), ['busy'])
  deepStrictEqual(useResource(recoverAfterRelease), ['B', 'complete'])
  deepStrictEqual(useResource(recoverWithTerminals), ['B', 'complete'])
})

test('the index construction waits for release even on ordinary success', () => {
  const traceSuccess = (recover: Recover): string[] => {
    const events: string[] = []
    const live = new Subject<string>()
    const input$ = live.pipe(finalize(() => events.push('release')))
    const backup$ = defer(() => {
      events.push('open')
      return of('B')
    })
    recover(input$, backup$).subscribe({
      next: value => events.push(value),
      complete: () => events.push('complete')
    })
    live.next('A')
    live.complete()
    return events
  }
  const expected = ['A', 'complete', 'release']
  deepStrictEqual(traceSuccess(native), expected)
  deepStrictEqual(traceSuccess(recoverImmediately), expected)
  deepStrictEqual(traceSuccess(recoverAfterRelease), ['A', 'release', 'complete'])
  deepStrictEqual(traceSuccess(recoverWithTerminals), expected)
})

test('a terminal record can complete a nested recovery while A is still being delivered', () => {
  const expected = ['A', 'release', 'open', 'B', 'complete', 'back in A']
  deepStrictEqual(traceOrder(native, 'inside next'), expected)
  deepStrictEqual(traceOrder(recoverImmediately, 'inside next'), ['A', 'open', 'B', 'release', 'back in A', 'complete'])
  deepStrictEqual(traceOrder(recoverAfterRelease, 'inside next'), ['A', 'release', 'open', 'B', 'back in A', 'complete'])
  deepStrictEqual(traceOrder(recoverWithTerminals, 'inside next'), expected)
})
