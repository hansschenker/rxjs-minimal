import { strictEqual } from 'node:assert/strict'
import { performance } from 'node:perf_hooks'
import { map, mergeMap, of, range, type Observable } from 'rxjs'

// Run on an idle machine. Both descriptions are built before the timed region.
const size = 200_000
const pairs = 16
const double = (value: number): number => value * 2
const input$: Observable<number> = range(0, size)
const native$: Observable<number> = input$.pipe(map(double))
const derived$: Observable<number> = input$.pipe(mergeMap(value => of(double(value))))

const measure = (source$: Observable<number>): number => {
  let count = 0
  let sum = 0
  let completed = false
  const start = performance.now()
  source$.subscribe({
    next(value: number) {
      count++
      sum += value
    },
    complete() {
      completed = true
    }
  })
  const duration = performance.now() - start

  strictEqual(completed, true)
  strictEqual(count, size)
  strictEqual(sum, size * (size - 1))
  return duration
}

const median = (samples: number[]): number => {
  const sorted = [...samples].sort((a, b) => a - b)
  const middle = Math.floor(sorted.length / 2)
  return (sorted[middle] + sorted[sorted.length - 1 - middle]) / 2
}

const nativeTimes: number[] = []
const derivedTimes: number[] = []
for (let i = 0; i < 6; i++) {
  measure(native$)
  measure(derived$)
}

for (let i = 0; i < pairs; i++) {
  if (i % 2 === 0) {
    nativeTimes.push(measure(native$))
    derivedTimes.push(measure(derived$))
  } else {
    derivedTimes.push(measure(derived$))
    nativeTimes.push(measure(native$))
  }
}

console.log('Node', process.version, '·', size, 'numbers per subscription ·', pairs, 'samples per implementation')
console.table([
  { implementation: 'map(double)', medianMs: median(nativeTimes).toFixed(3) },
  { implementation: 'mergeMap(x => of(double(x)))', medianMs: median(derivedTimes).toFixed(3) }
])
