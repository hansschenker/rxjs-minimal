// MIN-17 · RxJS 7.8.2 · Run with node --test examples/verify-min-17.mts
import { deepStrictEqual, strictEqual } from 'node:assert/strict'
import { test } from 'node:test'
import {
  EMPTY, EmptyError, Subject, catchError, defer, dematerialize, finalize, from,
  materialize, mergeMap, of, share, tap, throwError,
  type Observable, type ObservableNotification, type Subscription
} from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { firstByName, firstWithReceiver, passes, type Predicate, type Search } from './min-16.mts'
import { decideFirst, firstWithRecords, keepMatches, type Project } from './min-17.mts'

const searches = [firstByName, firstWithReceiver, firstWithRecords]
const values = { a: 42, b: 65, c: 90 }
const failure = new Error('reader failed')
const absent = Symbol('EmptyError')
const clock = (): TestScheduler => new TestScheduler(
  (actual: unknown, expected: unknown): void => deepStrictEqual(actual, expected)
)

const cases = [
  { name: 'match then failure', input: '-a-b-#', output: '---(b|)', span: '^--!' },
  { name: 'match then silence', input: '-a-b---', output: '---(b|)', span: '^--!' },
  { name: 'failure without a pass', input: '-a-#', output: '---#', span: '^--!', error: failure },
  { name: 'end without a pass', input: '-a-|', output: '---#', span: '^--!', error: absent },
  { name: 'cancel during silence', input: '-a----', cancel: '----!', output: '', span: '^---!' }
]

for (const { name, input, cancel, output, span, error } of cases) {
  test('first, receiver and records give the predicted notifications and lifetime — ' + name, () => {
    for (const search of searches) {
      clock().run(({ cold, expectObservable, expectSubscriptions }) => {
        const scores$ = cold(input, values, failure)
        const result$ = search(scores$, passes).pipe(
          catchError((err: unknown) => throwError(() => err instanceof EmptyError ? absent : err))
        )
        expectObservable(result$, cancel).toBe(output, values, error)
        expectSubscriptions(scores$.subscriptions).toBe(span)
      })
    }
  })
}

// A tempting reduction. This single projection cannot tell whether a previous
// match is still being delivered when another record arrives.
const oneStage: Search = <T,>(scores$: Observable<T>, matches: Predicate<T>) =>
  scores$.pipe(
    materialize(),
    mergeMap((event, index): Observable<ObservableNotification<T>> => {
      if (event.kind === 'E') return of(event)
      if (event.kind === 'C') return of({ kind: 'E', error: new EmptyError() } as const)
      return matches(event.value, index, scores$) ? of(event, { kind: 'C' } as const) : EMPTY
    }),
    dematerialize()
  )

test('even the shortcut agrees on the exact prefix, result and release on 1,093 ordinary inputs twice', () => {
  const alphabet = [59, 60, 90]
  for (let length = 0; length <= 6; length++) {
    for (let code = 0; code < alphabet.length ** length; code++) {
      const scores = Array.from({ length }, (_, i) =>
        alphabet[Math.floor(code / alphabet.length ** i) % alphabet.length])
      const match = scores.findIndex(score => score >= 60)
      const prefix = match < 0 ? scores : scores.slice(0, match + 1)
      const expected = match < 0 ? [absent, 'release'] : [scores[match], 'complete', 'release']
      for (const search of [...searches, oneStage]) {
        const read: number[] = []
        const events: unknown[] = []
        const scores$ = from(scores).pipe(
          tap(score => read.push(score)), finalize(() => events.push('release'))
        )
        const result$ = search(scores$, passes)
        for (let run = 0; run < 2; run++) {
          read.length = events.length = 0
          const subscription = result$.subscribe({
            next: score => events.push(score),
            error: (err: unknown) => events.push(err instanceof EmptyError ? absent : err),
            complete: () => events.push('complete')
          })
          strictEqual(subscription.closed, true)
          deepStrictEqual(read, prefix)
          deepStrictEqual(events, expected)
        }
      }
    }
  }
})

test('a completion-shaped value reaches the display intact and an error keeps its identity', () => {
  const payload = { kind: 'C' } as const
  for (const search of searches) {
    const events: unknown[] = []
    search(of(payload), () => true).subscribe({
      next: value => events.push(value), complete: () => events.push('complete')
    })
    search(throwError(() => payload), () => true).subscribe({
      error: (err: unknown) => events.push(err)
    })
    deepStrictEqual(events, [payload, 'complete', payload])
    strictEqual(events[0], payload)
    strictEqual(events[2], payload)
  }
})

test('a late joiner can still take a second pass from the shared input', () => {
  for (const search of searches) {
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const source$ = cold('-b-c-|', values)
      const shared$ = source$.pipe(share())
      const result$ = search(shared$, passes)
      expectObservable(shared$).toBe('-b-c-|', values)
      expectObservable(result$).toBe('-(b|)', values)
      expectObservable(result$, '--^').toBe('---(c|)', values)
      expectSubscriptions(source$.subscriptions).toBe('^----!')
    })
  }
})

type Action = 'pass' | 'complete' | 'error' | 'cancel' | 'throw'
const feedback = (search: Search, action: Action): unknown[] => {
  const scores = new Subject<number>()
  const events: unknown[] = []
  const subscription: Subscription = search(scores, score => {
    if (action === 'throw' && score === 90) throw failure
    return passes(score)
  }).subscribe({
    next: score => {
      events.push(score)
      if (score !== 65) return
      if (action === 'pass' || action === 'throw') scores.next(90)
      if (action === 'complete') scores.complete()
      if (action === 'error') scores.error(failure)
      if (action === 'cancel') subscription.unsubscribe()
      events.push('returned')
    },
    error: (err: unknown) => events.push(err instanceof EmptyError ? absent : err),
    complete: () => events.push('complete')
  })
  scores.next(42)
  scores.next(65)
  strictEqual(scores.observed, false)
  return events
}

test('after two rejections the third record must decide between a first pass and absence', () => {
  for (const search of [...searches, oneStage]) {
    const events: unknown[] = []
    const display = {
      next: (score: number) => events.push(score),
      error: (err: unknown) => events.push(err instanceof EmptyError ? absent : err),
      complete: () => events.push('complete')
    }
    search(of(42, 55, 90), passes).subscribe(display)
    deepStrictEqual(events, [90, 'complete'])
    events.length = 0
    search(of(42, 55), passes).subscribe(display)
    deepStrictEqual(events, [absent])
  }
})

test('a second pass during delivery gives the shortcut two winners', () => {
  for (const search of searches) {
    deepStrictEqual(feedback(search, 'pass'), [65, 'returned', 'complete'])
  }
  deepStrictEqual(feedback(oneStage, 'pass'), [65, 90, 'complete', 'returned'])
})

test('nested completion gives the shortcut an EmptyError after a match', () => {
  for (const search of searches) {
    deepStrictEqual(feedback(search, 'complete'), [65, 'complete', 'returned'])
  }
  deepStrictEqual(feedback(oneStage, 'complete'), [65, absent, 'returned'])
})

test('a nested failure wins and cancellation suppresses the pending completion', () => {
  for (const search of searches) {
    deepStrictEqual(feedback(search, 'error'), [65, failure, 'returned'])
    deepStrictEqual(feedback(search, 'throw'), [65, failure, 'returned'])
    deepStrictEqual(feedback(search, 'cancel'), [65, 'returned'])
  }
})

// Wrap the same projections in the test only. Increment on inner subscription.
test('inner starts follow the position of the match, including the no-match terminal', () => {
  const countStarts = (project: Project<number>, started: () => void): Project<number> =>
    (event, index) => {
      const inner$ = project(event, index)
      return defer(() => {
        started()
        return inner$
      })
    }
  for (const position of [1, 1_000, 100_000, null]) {
    const scores = Array<number>(100_000).fill(42)
    if (position !== null) scores[position - 1] = 65
    let reads = 0
    let selections = 0
    let decisions = 0
    const input$ = from(scores).pipe(tap(() => { reads++ }))
    const result$ = input$.pipe(
      materialize(),
      mergeMap(countStarts(keepMatches(input$, passes), () => { selections++ })),
      mergeMap(countStarts(decideFirst, () => { decisions++ })),
      dematerialize()
    )
    deepStrictEqual([reads, selections, decisions], [0, 0, 0])
    const events: unknown[] = []
    result$.subscribe({
      next: score => events.push(score),
      error: (err: unknown) => events.push(err instanceof EmptyError ? absent : err),
      complete: () => events.push('complete')
    })
    deepStrictEqual(events, position === null ? [absent] : [65, 'complete'])
    strictEqual(reads, position ?? scores.length)
    strictEqual(selections, position ?? scores.length + 1)
    strictEqual(decisions, 1)
  }
})
