// MIN-12 · RxJS 7.8.2 · Run with node --test examples/verify-min-12.mts
import { deepStrictEqual, strictEqual } from 'node:assert/strict'
import { test } from 'node:test'
import { EMPTY, Subject, from, mergeMap, of, share, take, tap } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { selectNative, selectWithMergeMap, type Select } from './min-12.mts'

const workflows = [selectNative, selectWithMergeMap]
const clock = (): TestScheduler => new TestScheduler(
  (actual: unknown, expected: unknown): void => deepStrictEqual(actual, expected)
)

// Deliberately wrong. This position counts all scores, even the failures.
const selectBySourceIndex: Select = scores$ =>
  scores$.pipe(mergeMap((score, i) => score >= 60 && i % 2 === 0 ? of(score) : EMPTY))

test('a single index gives the same count, sum and completion but reverses the readings', () => {
  const scores = { a: 42, b: 65, c: 90 }
  for (const select of [...workflows, selectBySourceIndex]) {
    const summary = { count: 0, sum: 0, completed: false }
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const input$ = cold('-a-b-c-c-b-|', scores)
      const output$ = select(input$).pipe(tap({
        next: score => {
          summary.count++
          summary.sum += score
        },
        complete: () => { summary.completed = true }
      }))
      const expected = select === selectBySourceIndex ? '-----c---b-|' : '---b---c---|'
      expectObservable(output$).toBe(expected, scores)
      expectSubscriptions(input$.subscriptions).toBe('^----------!')
    })
    deepStrictEqual(summary, { count: 2, sum: 155, completed: true })
  }
})

test('all 1,093 sequences of length 0 through 6 over 59, 60 and 90 match an independent rule twice', () => {
  const alphabet = [59, 60, 90]
  for (let length = 0; length <= 6; length++) {
    for (let code = 0; code < alphabet.length ** length; code++) {
      const scores = Array.from({ length }, (_, i) =>
        alphabet[Math.floor(code / alphabet.length ** i) % alphabet.length])
      const expected: number[] = []
      let keep = true
      for (const score of scores) {
        if (score < 60) continue
        if (keep) expected.push(score)
        keep = !keep
      }
      for (const select of workflows) {
        const result$ = select(from(scores))
        for (let run = 0; run < 2; run++) {
          const actual: number[] = []
          let completed = false
          result$.subscribe({
            next: score => actual.push(score),
            complete: () => { completed = true }
          })
          deepStrictEqual(actual, expected, JSON.stringify(scores))
          strictEqual(completed, true)
        }
      }
    }
  }
})

test('failure crosses both selections immediately, even after a suppressed pass', () => {
  const scores = { a: 60, b: 65 }
  const failure = new Error('sensor failed')
  for (const select of workflows) {
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const input$ = cold('-a-b-#', scores, failure)
      expectObservable(select(input$)).toBe('-a---#', scores, failure)
      expectSubscriptions(input$.subscriptions).toBe('^----!')
    })
  }
})

test('leaving before the next selected score closes the source silently', () => {
  const scores = { a: 60, b: 65, c: 90 }
  for (const select of workflows) {
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const input$ = cold('-a-b-c-|', scores)
      expectObservable(select(input$), '----!').toBe('-a', scores)
      expectSubscriptions(input$.subscriptions).toBe('^---!')
    })
  }
})

test('downstream take(1) stops synchronous production on the first passing score', () => {
  for (const select of workflows) {
    const produced: number[] = []
    const delivered: number[] = []
    const input$ = of(59, 60, 90).pipe(tap(score => produced.push(score)))
    select(input$).pipe(take(1)).subscribe(score => delivered.push(score))
    deepStrictEqual(produced, [59, 60])
    deepStrictEqual(delivered, [60])
  }
})

test('sharing the source or sharing the selections changes which pass a late observer sees', () => {
  const scores = { a: 65, b: 70, c: 75, d: 80 }
  for (const select of workflows) {
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const first$ = cold('-a-b-c-d-|', scores)
      const second$ = cold('-a-b-c-d-|', scores)
      const separate$ = select(first$.pipe(share()))
      const together$ = select(second$).pipe(share())
      for (const result$ of [separate$, together$]) {
        expectObservable(result$).toBe('-a---c---|', scores)
      }
      expectObservable(separate$, '--^').toBe('---b---d-|', scores)
      expectObservable(together$, '--^').toBe('-----c---|', scores)
      expectSubscriptions(first$.subscriptions).toBe('^--------!')
      expectSubscriptions(second$.subscriptions).toBe('^--------!')
    })
  }
})

test('completion during delivery exposes an active inner in the two-stage reduction', () => {
  const trace = (select: Select): string[] => {
    const scores = new Subject<number>()
    const events: string[] = []
    select(scores).subscribe({
      next: score => {
        events.push(String(score))
        scores.complete()
        events.push('returned')
      },
      complete: () => events.push('complete')
    })
    scores.next(65)
    return events
  }
  deepStrictEqual(trace(selectNative), ['65', 'complete', 'returned'])
  deepStrictEqual(trace(selectWithMergeMap), ['65', 'returned', 'complete'])
})
