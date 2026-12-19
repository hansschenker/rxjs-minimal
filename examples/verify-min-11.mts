// MIN-11 · RxJS 7.8.2 · Run with node --test examples/verify-min-11.mts
import { deepStrictEqual, strictEqual } from 'node:assert/strict'
import { test } from 'node:test'
import {
  dematerialize, materialize, mergeMap, of, scan, share, timer,
  type Observable, type ObservableNotification, type SchedulerLike
} from 'rxjs'
import { throwError } from 'rxjs' // Alternative vocabulary only.
import {
  NEVER, catchError, concatWith, defaultIfEmpty, defer, delay, finalize, map, pairwise, startWith, take
} from 'rxjs' // Reference and test harness only.
import { TestScheduler } from 'rxjs/testing'

type Pair<T> = { kind: 'pair', first: T, second: T }
type Report<T> = Pair<T> | { kind: 'incomplete' } | { kind: 'fault', error: unknown }
type Display<T> = { kind: 'waiting' } | Report<T>
type State<T> = Display<T> | { kind: 'one', first: T }
type Workflow = <T>(sensor$: Observable<T>, clock: SchedulerLike) => Observable<Display<T>>
type Stop = <T>(source$: Observable<T>) => Observable<T>

// A source terminal can decide the outcome before a second reading arrives.
const update = <T,>(state: State<T>, event: ObservableNotification<T>): State<T> => {
  if (state.kind !== 'waiting' && state.kind !== 'one') return state
  if (event.kind === 'E') return { kind: 'fault', error: event.error }
  if (event.kind === 'C') return { kind: 'incomplete' }
  return state.kind === 'waiting'
    ? { kind: 'one', first: event.value }
    : { kind: 'pair', first: state.first, second: event.value }
}

const reports = <T,>(sensor$: Observable<T>): Observable<Report<T>> =>
  sensor$.pipe(
    materialize(),
    scan<ObservableNotification<T>, State<T>>(update, { kind: 'waiting' }),
    mergeMap(state => state.kind === 'waiting' || state.kind === 'one' ? of() : of(state))
  )

// End the sensor connection in the turn that produces the report.
const stopWithCompletion: Stop = source$ =>
  source$.pipe(
    mergeMap(value => of({ kind: 'N', value } as const, { kind: 'C' } as const)),
    dematerialize()
  )

const buildDisplay = (stop: Stop): Workflow => <T,>(sensor$: Observable<T>, clock: SchedulerLike) => {
  const waiting$ = of<Display<T>>({ kind: 'waiting' })
  const delayed$ = stop(reports(sensor$)).pipe(
    mergeMap(report => timer(5, clock).pipe(mergeMap(() => of(report))))
  )
  return of(waiting$, delayed$).pipe(mergeMap(stage$ => stage$, 1), share())
}

const withSeven = buildDisplay(stopWithCompletion)

// Change one permitted operation. All real sensor errors are already report values.
// The only remaining error here is the report sent through this private channel.
const stopWithError: Stop = <T,>(source$: Observable<T>): Observable<T> =>
  source$.pipe(
    mergeMap(report => throwError(() => report)),
    materialize(),
    mergeMap(event => event.kind === 'E' ? of<T>(event.error) : of())
  )

const withThrowError = buildDisplay(stopWithError)

// The application-level description and test instrumentation can use the full API.
const reference: Workflow = <T,>(sensor$: Observable<T>, clock: SchedulerLike) =>
  sensor$.pipe(
    pairwise(),
    take(1),
    map(([first, second]): Report<T> => ({ kind: 'pair', first, second })),
    defaultIfEmpty({ kind: 'incomplete' } as const),
    catchError((error: unknown) => of({ kind: 'fault', error } as const)),
    delay(5, clock),
    startWith({ kind: 'waiting' } as const),
    share()
  )

const workflows = [reference, withSeven, withThrowError]
const createClock = (): TestScheduler => new TestScheduler(
  (actual: unknown, expected: unknown): void => deepStrictEqual(actual, expected)
)
const fault = { reason: 'offline' }
const readings = { a: 'A', b: 'B', c: 'C' }
const displays = {
  w: { kind: 'waiting' },
  p: { kind: 'pair', first: 'A', second: 'B' },
  i: { kind: 'incomplete' },
  f: { kind: 'fault', error: fault }
}

const cases = [
  { name: 'two readings release an open sensor five ticks before delivery',
    input: '-a-b------', output: 'w-------(p|)', connection: '^--!' },
  { name: 'later readings and a later failure cannot replace the pair',
    input: '-a-b-c-#', output: 'w-------(p|)', connection: '^--!' },
  { name: 'empty completion decides an incomplete run',
    input: '--|', output: 'w------(i|)', connection: '^-!' },
  { name: 'completion after one reading decides an incomplete run',
    input: '-a--|', output: 'w--------(i|)', connection: '^---!' },
  { name: 'a failure before any reading becomes a fault report',
    input: '--#', output: 'w------(f|)', connection: '^-!' },
  { name: 'a failure after one reading becomes a fault report',
    input: '-a--#', output: 'w--------(f|)', connection: '^---!' },
  { name: 'silence supplies no decision, even after five ticks',
    input: '----------', cancel: '--------!', output: 'w', connection: '^-------!' },
  { name: 'cancelling while waiting for B releases the sensor immediately',
    input: '-a---b|', cancel: '---!', output: 'w', connection: '^--!' }
]

for (const { name, input, cancel, output, connection } of cases) {
  test(name, () => {
    for (const workflow of workflows) {
      const clock = createClock()
      clock.run(({ cold, expectObservable, expectSubscriptions }) => {
        const sensor$ = cold(input, readings, fault)
        expectObservable(workflow(sensor$, clock), cancel).toBe(output, displays)
        expectSubscriptions(sensor$.subscriptions).toBe(connection)
      })
    }
  })
}

test('a newcomer shares the pending delivery after the sensor has disconnected', () => {
  for (const workflow of workflows) {
    const clock = createClock()
    clock.run(({ cold, expectObservable, expectSubscriptions }) => {
      const sensor$ = cold('-a-b-----', readings)
      const display$ = workflow(sensor$, clock)
      expectObservable(display$).toBe('w-------(p|)', displays)
      expectObservable(display$, '-----^').toBe('--------(p|)', displays)
      expectSubscriptions(sensor$.subscriptions).toBe('^--!')
    })
  }
})

test('the last departure cancels delivery and a fresh run must collect both readings', () => {
  for (const workflow of workflows) {
    const clock = createClock()
    clock.run(({ cold, expectObservable, expectSubscriptions }) => {
      const sensor$ = cold('-a-b----', readings)
      const display$ = workflow(sensor$, clock)
      expectObservable(display$, '----!').toBe('w', displays)
      expectObservable(display$, '--^---!').toBe('')
      expectObservable(display$, '-------^').toBe('-------w-------(p|)', displays)
      expectSubscriptions(sensor$.subscriptions).toBe(['^--!', '-------^--!'])
    })
  }
})

test('after completion a new display starts a fresh run without replay', () => {
  for (const workflow of workflows) {
    const clock = createClock()
    clock.run(({ cold, expectObservable, expectSubscriptions }) => {
      const sensor$ = cold('-a-b---', readings)
      const display$ = workflow(sensor$, clock)
      expectObservable(display$).toBe('w-------(p|)', displays)
      expectObservable(display$, '---------^').toBe('---------w-------(p|)', displays)
      expectSubscriptions(sensor$.subscriptions).toBe(['^--!', '---------^--!'])
    })
  }
})

test('synchronous readings keep both opaque references and both displays get the same report', () => {
  for (const workflow of workflows) {
    const clock = createClock()
    const events: string[] = []
    const first = Object.freeze({})
    const second = Object.freeze({})
    const delivered: Pair<object>[] = []
    clock.run(() => {
      const sensor$ = defer(() => {
        events.push('connect ' + clock.frame)
        return of(first, second).pipe(
          concatWith(NEVER),
          finalize(() => events.push('release ' + clock.frame))
        )
      })
      const display$ = workflow(sensor$, clock)
      strictEqual(events.length, 0)
      const record = (value: Display<object>): void => {
        events.push(value.kind + ' ' + clock.frame)
        if (value.kind === 'pair') delivered.push(value)
      }
      display$.subscribe(record)
      display$.subscribe(record)
    })
    deepStrictEqual(events, ['waiting 0', 'connect 0', 'release 0', 'pair 5', 'pair 5'])
    strictEqual(delivered[0].first, first)
    strictEqual(delivered[0].second, second)
    strictEqual(delivered[0], delivered[1])
  }
})

test('an error shaped like a successful report stays the original fault object', () => {
  for (const workflow of workflows) {
    const clock = createClock()
    const error = { kind: 'pair', first: 'A', second: 'B' }
    const received: Display<never>[] = []
    clock.run(() => {
      workflow(throwError(() => error), clock).subscribe(value => received.push(value))
    })
    deepStrictEqual(received, [{ kind: 'waiting' }, { kind: 'fault', error }])
    const report = received[1]
    strictEqual(report.kind, 'fault')
    strictEqual(report.error, error)
  }
})

test('the first display leaves while another is still waiting for B', () => {
  for (const workflow of workflows) {
    const clock = createClock()
    clock.run(({ cold, expectObservable, expectSubscriptions }) => {
      const sensor$ = cold('-a---b-----', readings)
      const display$ = workflow(sensor$, clock)
      expectObservable(display$, '---!').toBe('w', displays)
      expectObservable(display$, '--^').toBe('----------(p|)', displays)
      expectSubscriptions(sensor$.subscriptions).toBe('^----!')
    })
  }
})

test('leaving during waiting prevents even the first connection', () => {
  for (const workflow of workflows) {
    const clock = createClock()
    clock.run(({ cold, expectObservable, expectSubscriptions }) => {
      const sensor$ = cold('-a-b|', readings)
      expectObservable(workflow(sensor$, clock).pipe(take(1))).toBe('(w|)', displays)
      expectSubscriptions(sensor$.subscriptions).toBe([])
    })
  }
})

test('stopping after the delay gives the same output but holds the sensor five ticks longer', () => {
  const clock = createClock()
  clock.run(({ cold, expectObservable, expectSubscriptions }) => {
    const early$ = cold('-a-b-------', readings)
    const late$ = cold('-a-b-------', readings)
    expectObservable(reports(early$).pipe(take(1), delay(5, clock))).toBe('--------(p|)', displays)
    expectObservable(reports(late$).pipe(delay(5, clock), take(1))).toBe('--------(p|)', displays)
    expectSubscriptions(early$.subscriptions).toBe('^--!')
    expectSubscriptions(late$.subscriptions).toBe('^-------!')
  })
})
