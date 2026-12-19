// MIN-04 · RxJS 7.8.2 · Run with node --test examples/verify-min-04.mts
import { deepStrictEqual } from 'node:assert/strict'
import { test } from 'node:test'
import {
  Subject, concatMap, exhaustAll, exhaustMap, map, mergeMap, of, share, switchMap,
  type Observable, type OperatorFunction
} from 'rxjs'
import { TestScheduler } from 'rxjs/testing'

const clock = (): TestScheduler => new TestScheduler(
  (actual: unknown, expected: unknown): void => deepStrictEqual(actual, expected)
)

type Project = (request: string, index: number) => Observable<string>
type Trace = {
  output: string
  a: string
  b: string | string[]
  projections: string[]
}
type Policy = {
  name: string
  flatten: (project: Project) => OperatorFunction<string, string>
  ordinary: Trace
  silent: Trace
  feedback: string[]
}

// A starts at 1. B arrives at 3. The outer completes at 4.
// Projection records use request:index@frame. An empty subscription list means no connection.
const both = ['A:0@1', 'B:1@3']
const first = ['A:0@1']
const queued: Trace = {
  output: '-----a-b|', a: '-^----!', b: '------^-!', projections: ['A:0@1', 'B:1@6']
}
const blocked: Trace = { output: '', a: '-^------!', b: [], projections: first }
const latest: Trace = { output: '----b|', a: '-^-!', b: '---^-!', projections: both }

const policies: readonly Policy[] = [
  {
    name: 'mergeMap', flatten: project => mergeMap(project),
    ordinary: { output: '----ba|', a: '-^----!', b: '---^-!', projections: both },
    silent: { output: '----b', a: '-^------!', b: '---^-!', projections: both },
    feedback: ['a', 'b', 'x']
  },
  {
    name: 'mergeMap(project, 1)', flatten: project => mergeMap(project, 1),
    ordinary: queued, silent: blocked, feedback: ['a', 'x', 'b']
  },
  {
    name: 'concatMap', flatten: project => concatMap(project),
    ordinary: queued, silent: blocked, feedback: ['a', 'x', 'b']
  },
  {
    name: 'switchMap', flatten: project => switchMap(project),
    ordinary: latest, silent: latest, feedback: ['a', 'b']
  },
  {
    name: 'exhaustMap', flatten: project => exhaustMap(project),
    ordinary: { output: '-----a|', a: '-^----!', b: [], projections: first },
    silent: blocked, feedback: ['a', 'x']
  }
]

for (const { name, flatten, ordinary, silent, feedback } of policies) {
  for (const scenario of [
    { title: 'A finishes', innerA: '----a|', expected: ordinary },
    { title: 'A stays silent and open', innerA: '---------', cancel: '--------!', expected: silent }
  ]) {
    test(name + ' when ' + scenario.title, () => {
      const scheduler = clock()
      const projections: string[] = []
      const { innerA, expected } = scenario

      scheduler.run(({ cold, expectObservable, expectSubscriptions }) => {
        const outer$ = cold<string>('-A-B|')
        const a$ = cold<string>(innerA)
        const b$ = cold<string>('-b|')
        const project: Project = (request, index) => {
          projections.push(request + ':' + index + '@' + scheduler.frame)
          return request === 'A' ? a$ : b$
        }

        expectObservable(outer$.pipe(flatten(project)), scenario.cancel).toBe(expected.output)
        expectSubscriptions(outer$.subscriptions).toBe('^---!')
        expectSubscriptions(a$.subscriptions).toBe(expected.a)
        expectSubscriptions(b$.subscriptions).toBe(expected.b)
      })
      deepStrictEqual(projections, expected.projections)
    })
  }

  test(name + ' when receiving the first value triggers B synchronously', () => {
    const outer = new Subject<string>()
    const events: string[] = []
    const project: Project = request => request === 'A' ? of('a', 'x') : of('b')
    outer.pipe(flatten(project)).subscribe({
      next: value => {
        events.push(value)
        if (value === 'a') outer.next('B')
      },
      complete: () => events.push('complete')
    })
    outer.next('A')
    outer.complete()
    deepStrictEqual(events, [...feedback, 'complete'])
  })
}

test('mergeMap with two slots starts C then D in arrival order as capacity returns', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const outer$ = cold<string>('-ABCD|')
    const a$ = cold<string>('-------a|')
    const b$ = cold<string>('---b|')
    const c$ = cold<string>('-c|')
    const d$ = cold<string>('-d|')
    const work: Record<string, Observable<string>> = { A: a$, B: b$, C: c$, D: d$ }

    expectObservable(outer$.pipe(mergeMap(key => work[key], 2))).toBe('-----b-cad|')
    expectSubscriptions(outer$.subscriptions).toBe('^----!')
    expectSubscriptions(a$.subscriptions).toBe('-^-------!')
    expectSubscriptions(b$.subscriptions).toBe('--^---!')
    expectSubscriptions(c$.subscriptions).toBe('------^-!')
    expectSubscriptions(d$.subscriptions).toBe('--------^-!')
  })
})

for (const end of ['inner error', 'observer cancellation']) {
  test(end + ' closes active subscriptions and leaves C unprojected', () => {
    const projected: string[] = []
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const outer$ = cold<string>('-ABC---|')
      const a$ = cold<string>('-----a|')
      const b$ = cold<string>(end === 'inner error' ? '--#' : '----b|')
      const result$ = outer$.pipe(mergeMap(request => {
        projected.push(request)
        return request === 'A' ? a$ : b$
      }, 2))

      if (end === 'inner error') expectObservable(result$).toBe('----#')
      else expectObservable(result$, '----!').toBe('')
      expectSubscriptions(outer$.subscriptions).toBe('^---!')
      expectSubscriptions(a$.subscriptions).toBe('-^--!')
      expectSubscriptions(b$.subscriptions).toBe('--^-!')
    })
    deepStrictEqual(projected, ['A', 'B'])
  })
}

test('switching away from shared A leaves its other observer connected', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const outer$ = cold<string>('-A-B|')
    const producer$ = cold<string>('----a|')
    const shared$ = producer$.pipe(share())
    const b$ = cold<string>('-b|')

    expectObservable(shared$, '-^').toBe('-----a|')
    expectObservable(outer$.pipe(switchMap(key => key === 'A' ? shared$ : b$))).toBe('----b|')
    expectSubscriptions(producer$.subscriptions).toBe('-^----!')
    expectSubscriptions(b$.subscriptions).toBe('---^-!')
  })
})

test('projecting before exhaustAll can fail on B while exhaustMap skips that projection', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const outer$ = cold<string>('-A-B|')
    const a$ = cold<string>('----a|')
    const failure = new Error('B was projected')
    const project: Project = key => {
      if (key === 'B') throw failure
      return a$
    }

    expectObservable(outer$.pipe(exhaustMap(project))).toBe('-----a|')
    expectObservable(outer$.pipe(map(project), exhaustAll())).toBe('---#', {}, failure)
    expectSubscriptions(outer$.subscriptions).toBe(['^---!', '^--!'])
    expectSubscriptions(a$.subscriptions).toBe(['-^----!', '-^-!'])
  })
})

test('even a pure projection sees a different index after an ignored request', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const outer$ = cold<string>('-A-B--C|')
    const a$ = cold('---x|', { x: 'A0' })
    const project: Project = (key, index) => key === 'A' ? a$ : of(key + index)

    expectObservable(outer$.pipe(exhaustMap(project))).toBe('----x-y|', { x: 'A0', y: 'C1' })
    expectObservable(outer$.pipe(map(project), exhaustAll())).toBe('----x-z|', { x: 'A0', z: 'C2' })
    expectSubscriptions(a$.subscriptions).toBe(['-^---!', '-^---!'])
    expectSubscriptions(outer$.subscriptions).toBe(['^------!', '^------!'])
  })
})
