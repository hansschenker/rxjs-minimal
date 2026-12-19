// MIN-13 · RxJS 7.8.2 · Run with node --test examples/verify-min-13.mts
import { deepStrictEqual, strictEqual } from 'node:assert/strict'
import { test } from 'node:test'
import {
  EMPTY, Subject, defer, filter, flatMap, map, mergeAll, mergeMap, of, take, type Observable
} from 'rxjs'
import { TestScheduler } from 'rxjs/testing'

const clock = (): TestScheduler => new TestScheduler(
  (actual: unknown, expected: unknown): void => deepStrictEqual(actual, expected)
)

test('flatMap is the very same function as mergeMap in RxJS 7.8.2', () => {
  strictEqual(flatMap, mergeMap)
})

const passes = (score: number): boolean => score >= 60
const double = (score: number): number => score * 2
const select = (score: number): Observable<number> => passes(score) ? of(score) : EMPTY
const project = (score: number): Observable<number> => of(double(score))
const selectAndProject = (score: number): Observable<number> => passes(score) ? project(score) : EMPTY

type ScoreWorkflow = (input$: Observable<number>) => Observable<number>
const native: ScoreWorkflow = input$ => input$.pipe(filter(passes), map(double))
const separate: ScoreWorkflow = input$ => input$.pipe(mergeMap(select), mergeMap(project))
const combined: ScoreWorkflow = input$ => input$.pipe(mergeMap(selectAndProject))

test('Taylor’s two examples compose on ordinary inputs, with one or two projections', () => {
  for (const run of [native, separate, combined]) {
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const input$ = cold('-a-b-c-|', { a: 42, b: 65, c: 90 })
      expectObservable(run(input$)).toBe('---b-c-|', { b: 130, c: 180 })
      expectSubscriptions(input$.subscriptions).toBe('^------!')
    })
  }
})

test('the two reductions subscribe to five and three inners for the same two outputs', () => {
  // Instrumentation only. Count a subscription when the wrapper starts, even for EMPTY.
  const starts: string[] = []
  const trace = (label: string, choose: typeof select) => (score: number): Observable<number> => {
    const inner$ = choose(score)
    return defer(() => {
      starts.push(label + score)
      return inner$
    })
  }
  const scores$ = of(42, 65, 90)
  const two$ = scores$.pipe(mergeMap(trace('keep ', select)), mergeMap(trace('double ', project)))
  const one$ = scores$.pipe(mergeMap(trace('both ', selectAndProject)))
  strictEqual(starts.length, 0)
  for (const result$ of [two$, one$]) {
    const values: number[] = []
    result$.subscribe(value => values.push(value))
    deepStrictEqual(values, [130, 180])
  }
  deepStrictEqual(starts, [
    'keep 42', 'keep 65', 'double 65', 'keep 90', 'double 90',
    'both 42', 'both 65', 'both 90'
  ])
})

test('choosing only index zero still exposes an error after the first score', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const input$ = cold<number>('--a--#', { a: 65 })
    const first$ = input$.pipe(mergeMap((x, i) => i === 0 ? of(x) : EMPTY))
    expectObservable(input$.pipe(take(1))).toBe('--(a|)', { a: 65 })
    expectObservable(first$).toBe('--a--#', { a: 65 })
    expectSubscriptions(input$.subscriptions).toBe(['^-!', '^----!'])
  })
})

// Reverse the question. Can we split mergeMap into projection and flattening?
type Project = (request: string, index: number) => Observable<string>
type Run = (input$: Observable<string>, work: Project, limit?: number) => Observable<string>
const direct: Run = (input$, work, limit = Infinity) => input$.pipe(mergeMap(work, limit))
const split: Run = (input$, work, limit = Infinity) => input$.pipe(map(work), mergeAll(limit))
const delayed: Run = (input$, work, limit = Infinity) =>
  input$.pipe(map((request, i) => defer(() => work(request, i))), mergeAll(limit))

test('ordinary overlap gives B before A and completion waits for A', () => {
  for (const run of [direct, split, delayed]) {
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const input$ = cold<string>('-A-B|')
      const a$ = cold<string>('----a|')
      const b$ = cold<string>('-b|')
      expectObservable(run(input$, request => request === 'A' ? a$ : b$)).toBe('----ba|')
      expectSubscriptions(input$.subscriptions).toBe('^---!')
      expectSubscriptions(a$.subscriptions).toBe('-^----!')
      expectSubscriptions(b$.subscriptions).toBe('---^-!')
    })
  }
})

test('an identity projection flattens the supplied inners like mergeAll, also with a queue', () => {
  for (const limit of [Infinity, 1]) {
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const a$ = cold<string>('----a|')
      const b$ = cold<string>('-b|')
      const work$ = cold('-A-B|', { A: a$, B: b$ })
      const expected = limit === 1 ? '-----a-b|' : '----ba|'
      expectObservable(work$.pipe(mergeAll(limit))).toBe(expected)
      expectObservable(work$.pipe(mergeMap(inner$ => inner$, limit))).toBe(expected)
      const bSpan = limit === 1 ? '------^-!' : '---^-!'
      expectSubscriptions(work$.subscriptions).toBe(['^---!', '^---!'])
      expectSubscriptions(a$.subscriptions).toBe(['-^----!', '-^----!'])
      expectSubscriptions(b$.subscriptions).toBe([bSpan, bSpan])
    })
  }
})

test('one slot gives the same subscriptions but changes when B is projected', () => {
  for (const run of [direct, split, delayed]) {
    const scheduler = clock()
    const calls: [string, number, number][] = []
    scheduler.run(({ cold, expectObservable, expectSubscriptions }) => {
      const input$ = cold<string>('-A-B|')
      const a$ = cold<string>('----a|')
      const b$ = cold<string>('-b|')
      const work: Project = (request, index) => {
        calls.push([request, index, scheduler.frame])
        return request === 'A' ? a$ : b$
      }
      expectObservable(run(input$, work, 1)).toBe('-----a-b|')
      expectSubscriptions(input$.subscriptions).toBe('^---!')
      expectSubscriptions(a$.subscriptions).toBe('-^----!')
      expectSubscriptions(b$.subscriptions).toBe('------^-!')
    })
    deepStrictEqual(calls, [['A', 0, 1], ['B', 1, run === split ? 3 : 6]])
  }
})

test('a throw while projecting B can prevent A from delivering at all', () => {
  const failure = new Error('invalid B')
  for (const run of [direct, split, delayed]) {
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const input$ = cold<string>('-A-B|')
      const a$ = cold<string>('----a|')
      const work: Project = request => {
        if (request === 'B') throw failure
        return a$
      }
      const eager = run === split
      expectObservable(run(input$, work, 1)).toBe(eager ? '---#' : '-----a#', { a: 'a' }, failure)
      expectSubscriptions(input$.subscriptions).toBe(eager ? '^--!' : '^---!')
      expectSubscriptions(a$.subscriptions).toBe(eager ? '-^-!' : '-^----!')
    })
  }
})

test('cancelling before A finishes can prevent the projection of B itself', () => {
  for (const run of [direct, split, delayed]) {
    const calls: string[] = []
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const input$ = cold<string>('-A-B---|')
      const a$ = cold<string>('----a|')
      const b$ = cold<string>('-b|')
      const work: Project = request => {
        calls.push(request)
        return request === 'A' ? a$ : b$
      }
      expectObservable(run(input$, work, 1), '----!').toBe('')
      expectSubscriptions(input$.subscriptions).toBe('^---!')
      expectSubscriptions(a$.subscriptions).toBe('-^--!')
      expectSubscriptions(b$.subscriptions).toBe([])
    })
    deepStrictEqual(calls, run === split ? ['A', 'B'] : ['A'])
  }
})

test('even without a limit, completing the source inside the projection can lose A', () => {
  // Deliberately effectful. This probes the reverse rewrite outside the Level A/B rules.
  for (const run of [direct, split, delayed]) {
    const requests = new Subject<string>()
    const events: string[] = []
    const work: Project = request => {
      events.push('enter')
      requests.complete()
      events.push('return')
      return defer(() => {
        events.push('start inner')
        return of(request)
      })
    }
    run(requests, work).subscribe({
      next: value => events.push(value),
      complete: () => events.push('complete')
    })
    requests.next('A')
    deepStrictEqual(events, run === split
      ? ['enter', 'complete', 'return']
      : ['enter', 'return', 'start inner', 'A', 'complete'])
  }
})
