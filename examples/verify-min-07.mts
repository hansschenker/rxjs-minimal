// MIN-07 · RxJS 7.8.2 · Run with node --test examples/verify-min-07.mts
import { deepStrictEqual } from 'node:assert/strict'
import { test } from 'node:test'
import {
  delay, dematerialize, finalize, materialize, mergeMap, observeOn, of,
  queueScheduler, share, subscribeOn, timer, type Observable, type SchedulerLike
} from 'rxjs'
import { TestScheduler } from 'rxjs/testing'

const clock = (): TestScheduler => new TestScheduler(
  (actual: unknown, expected: unknown): void => deepStrictEqual(actual, expected)
)

// Level C adds a single tick supplied by the scheduler. Each timer is on demand.
const startLater = <T,>(source$: Observable<T>, ms: number, s: SchedulerLike): Observable<T> =>
  timer(ms, s).pipe(mergeMap(() => source$))

const delayValues = <T,>(source$: Observable<T>, ms: number, s: SchedulerLike): Observable<T> =>
  source$.pipe(mergeMap(value => timer(ms, s).pipe(mergeMap(() => of(value)))))

// Reuse the terminal records from MIN-06.
const delayNotifications = <T,>(source$: Observable<T>, ms: number, s: SchedulerLike): Observable<T> =>
  delayValues(source$.pipe(materialize()), ms, s).pipe(dematerialize())

const startWithTerminals = <T,>(source$: Observable<T>, ms: number, s: SchedulerLike): Observable<T> =>
  timer(ms, s).pipe(mergeMap(() => source$.pipe(materialize())), dematerialize())

type Workflow = (source$: Observable<string>, ms: number, s: SchedulerLike) => Observable<string>
type Policy = 'activation' | 'values' | 'notifications'
type Trace = readonly [output: string, connection: string | string[]]
type Scenario = {
  title: string
  input: string
  live?: boolean
  cancel?: string
  expected: Record<Policy, Trace>
}

const workflows: Record<Policy, readonly Workflow[]> = {
  activation: [(source$, ms, s) => source$.pipe(subscribeOn(s, ms)), startLater, startWithTerminals],
  values: [(source$, ms, s) => source$.pipe(delay(ms, s)), delayValues],
  notifications: [(source$, ms, s) => source$.pipe(observeOn(s, ms)), delayNotifications]
}

// All three policies use the same 5 ms duration. Every row predicts the source lifetime too.
const scenarios: Scenario[] = [
  {
    title: 'on-demand source completes', input: '-a-b|',
    expected: {
      activation: ['------a-b|', '-----^---!'],
      values: ['------a-(b|)', '^---!'],
      notifications: ['------a-b|', '^---!']
    }
  },
  {
    title: 'source fails with both values pending', input: '-a-b#',
    expected: {
      activation: ['------a-b#', '-----^---!'],
      values: ['----#', '^---!'],
      notifications: ['------a-b#', '^---!']
    }
  },
  {
    title: 'source completes empty', input: '--|',
    expected: {
      activation: ['-------|', '-----^-!'],
      values: ['--|', '^-!'],
      notifications: ['-------|', '^-!']
    }
  },
  {
    title: 'observer leaves before the first tick', input: '-a|', cancel: '---!',
    expected: {
      activation: ['', []],
      values: ['', '^-!'],
      notifications: ['', '^-!']
    }
  },
  {
    title: 'observer leaves after A', input: '-a-b|', cancel: '-------!',
    expected: {
      activation: ['------a', '-----^-!'],
      values: ['------a', '^---!'],
      notifications: ['------a', '^---!']
    }
  },
  {
    title: 'live source has no replay', input: '-a-b--c-|', live: true,
    expected: {
      activation: ['------c-|', '-----^--!'],
      values: ['------a-b--(c|)', '^-------!'],
      notifications: ['------a-b--c-|', '^-------!']
    }
  }
]

for (const policy of ['activation', 'values', 'notifications'] as const) {
  for (const { title, input, live, cancel, expected } of scenarios) {
    test(policy + ' when ' + title, () => {
      const [output, connection] = expected[policy]
      const scheduler = clock()
      scheduler.run(({ cold, hot, expectObservable, expectSubscriptions }) => {
        for (const build of workflows[policy]) {
          const source$ = live ? hot<string>(input) : cold<string>(input)
          expectObservable(build(source$, 5, scheduler), cancel).toBe(output)
          expectSubscriptions(source$.subscriptions).toBe(connection)
        }
      })
    })
  }
}

test('one slot makes B wait to start its timer, even after the source has closed', () => {
  const scheduler = clock()
  scheduler.run(({ cold, expectObservable, expectSubscriptions }) => {
    const source$ = cold<string>('-a-b|')
    const queued$ = source$.pipe(mergeMap(value => timer(5, scheduler).pipe(mergeMap(() => of(value))), 1))

    expectObservable(source$.pipe(delay(5, scheduler))).toBe('------a-(b|)')
    expectObservable(queued$).toBe('------a----(b|)')
    expectSubscriptions(source$.subscriptions).toBe(['^---!', '^---!'])
  })
})

test('synchronous source finalization reveals a difference inside frame 5', () => {
  const trace = (build: Workflow): string[] => {
    const scheduler = clock()
    const events: string[] = []
    const record = (event: string): void => { events.push(event + '@' + scheduler.frame) }
    scheduler.run(() => {
      const source$ = of('A').pipe(finalize(() => record('release')))
      build(source$, 5, scheduler).subscribe({ next: record, complete: () => record('complete') })
    })
    return events
  }

  const expected = ['A@5', 'complete@5', 'release@5']
  deepStrictEqual(trace((source$, ms, s) => source$.pipe(subscribeOn(s, ms))), expected)
  deepStrictEqual(trace(startLater), ['A@5', 'release@5', 'complete@5'])
  deepStrictEqual(trace(startWithTerminals), expected)
})

test('zero delay can deliver inside subscribe or later in the same virtual frame', () => {
  for (const build of workflows.notifications) {
    const trace = (useQueue: boolean): string[] => {
      const scheduler = clock()
      const events: string[] = []
      scheduler.run(() => {
        build(of('A'), 0, useQueue ? queueScheduler : scheduler).subscribe({
          next: value => events.push(value + '@' + scheduler.frame),
          complete: () => events.push('complete@' + scheduler.frame)
        })
        events.push('returned@' + scheduler.frame)
      })
      return events
    }
    deepStrictEqual(trace(true), ['A@0', 'complete@0', 'returned@0'])
    deepStrictEqual(trace(false), ['returned@0', 'A@0', 'complete@0'])
  }
})

test('a late observer can join a pending delivery if the delay itself is shared', () => {
  for (const build of workflows.values) {
    const scheduler = clock()
    scheduler.run(({ cold, expectObservable, expectSubscriptions }) => {
      const first$ = cold<string>('-a-b|')
      const second$ = cold<string>('-a-b|')
      const shareSource$ = build(first$.pipe(share()), 5, scheduler)
      const shareDelivery$ = build(second$, 5, scheduler).pipe(share())

      expectObservable(shareSource$).toBe('------a-(b|)')
      expectObservable(shareSource$, '--^').toBe('--------(b|)')
      expectObservable(shareDelivery$).toBe('------a-(b|)')
      expectObservable(shareDelivery$, '--^').toBe('------a-(b|)')
      expectSubscriptions(first$.subscriptions).toBe('^---!')
      expectSubscriptions(second$.subscriptions).toBe('^---!')
    })
  }
})
