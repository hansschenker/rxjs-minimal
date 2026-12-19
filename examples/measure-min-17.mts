// MIN-17 · Run the semantic tests first, then run this benchmark separately.
import { deepStrictEqual, strictEqual } from 'node:assert/strict'
import { createRequire } from 'node:module'
import { performance } from 'node:perf_hooks'
import { EmptyError, from, type Observable } from 'rxjs'
import { firstByName, firstWithReceiver, passes } from './min-16.mts'
import { firstWithRecords } from './min-17.mts'

const size = 100_000
const warmups = 6
const rounds = 15
// One-based positions. Batch short searches so the timer covers many subscriptions.
const cases = [
  { position: 1, batch: 4_096 },
  { position: 1_000, batch: 64 },
  { position: size, batch: 1 },
  { position: null, batch: 1 }
]

const median = (samples: number[]): number => {
  const sorted = [...samples].sort((a, b) => a - b)
  const mid = Math.floor(sorted.length / 2)
  return (sorted[mid] + sorted[sorted.length - 1 - mid]) / 2
}

const complete = Symbol('complete')
const makeObserver = () => {
  const events: unknown[] = []
  return {
    events,
    next: (score: number) => events.push(score),
    error: (failure: unknown) => events.push(failure),
    complete: () => events.push(complete)
  }
}

const rows = cases.map(({ position, batch }) => {
  const scores = Array<number>(size).fill(42)
  if (position !== null) scores[position - 1] = 65
  const scores$ = from(scores)
  const workflows = [
    { name: 'first', result$: firstByName(scores$, passes) },
    { name: 'receiver', result$: firstWithReceiver(scores$, passes) },
    { name: 'records', result$: firstWithRecords(scores$, passes) }
  ]
  const observers = Array.from({ length: batch }, makeObserver)
  const measure = (result$: Observable<number>): number => {
    const start = performance.now()
    for (const observer of observers) result$.subscribe(observer)
    const elapsed = performance.now() - start

    for (const { events } of observers) {
      if (position === null) {
        strictEqual(events.length, 1)
        strictEqual(events[0] instanceof EmptyError, true)
      } else {
        deepStrictEqual(events, [65, complete])
      }
      events.length = 0
    }
    return elapsed * 1_000 / batch
  }

  const samples = workflows.map((): number[] => [])
  for (let round = 0; round < warmups + rounds; round++) {
    for (let slot = 0; slot < workflows.length; slot++) {
      const index = (round + slot) % workflows.length
      const time = measure(workflows[index].result$)
      if (round >= warmups) samples[index].push(time)
    }
  }
  const medians = workflows.map(({ name }, i) => [name, median(samples[i]).toFixed(3)])
  return { position: position ?? 'none', batch, ...Object.fromEntries(medians) }
})

const rxjs = createRequire(import.meta.url)('rxjs/package.json').version
console.log('RxJS', rxjs, '· Node', process.version, '· V8', process.versions.v8, '·', process.platform, process.arch)
console.log(size, 'available scores ·', warmups, 'warm-ups ·', rounds, 'timed rounds · median µs per subscription')
console.table(rows)
