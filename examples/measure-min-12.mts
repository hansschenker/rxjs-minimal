// MIN-12 · Run node --test examples/verify-min-12.mts first, then run this separately.
import { deepStrictEqual, strictEqual } from 'node:assert/strict'
import { createRequire } from 'node:module'
import { performance } from 'node:perf_hooks'
import { from, type Observable } from 'rxjs'
import { selectNative, selectWithMergeMap } from './min-12.mts'

const size = 100_000
const warmups = 6
const pairs = 16
// Each block contains an even number of passes, so the rule restarts on the next block.
const cases = [
  { passRate: '0%', block: [42, 55, 45, 50], expected: [] },
  { passRate: '50%', block: [42, 65, 55, 90], expected: [65] },
  { passRate: '100%', block: [65, 70, 80, 90], expected: [65, 80] }
]

const median = (samples: number[]): number => {
  const sorted = [...samples].sort((a, b) => a - b)
  const mid = Math.floor(sorted.length / 2)
  return (sorted[mid] + sorted[sorted.length - 1 - mid]) / 2
}

const checkOrder = (source$: Observable<number>, expected: number[]): void => {
  const received: number[] = []
  let completed = false
  source$.subscribe({
    next: score => received.push(score),
    complete: () => { completed = true }
  })
  strictEqual(completed, true)
  deepStrictEqual(received, expected)
}

const measure = (source$: Observable<number>, count: number, sum: number): number => {
  let received = 0
  let total = 0
  let completed = false
  const observer = {
    next(score: number) {
      received++
      total += score
    },
    complete() {
      completed = true
    }
  }
  const start = performance.now()
  source$.subscribe(observer)
  const elapsed = performance.now() - start
  strictEqual(completed, true)
  strictEqual(received, count)
  strictEqual(total, sum)
  return elapsed
}

const rows = cases.map(({ passRate, block, expected }) => {
  const scores = Array.from({ length: size }, (_, i) => block[i % block.length])
  const output = Array.from({ length: size / block.length }, () => expected).flat()
  const sum = output.reduce((total, score) => total + score, 0)
  const input$ = from(scores)
  const native$ = selectNative(input$)
  const derived$ = selectWithMergeMap(input$)
  checkOrder(native$, output)
  checkOrder(derived$, output)

  const run = (source$: Observable<number>): number => measure(source$, output.length, sum)
  for (let i = 0; i < warmups; i++) {
    run(native$)
    run(derived$)
  }

  const native: number[] = []
  const derived: number[] = []
  for (let i = 0; i < pairs; i++) {
    if (i % 2 === 0) {
      native.push(run(native$))
      derived.push(run(derived$))
    } else {
      derived.push(run(derived$))
      native.push(run(native$))
    }
  }
  return {
    passRate, outputs: output.length,
    filterMedianMs: median(native).toFixed(3),
    mergeMapMedianMs: median(derived).toFixed(3)
  }
})

const rxjs = createRequire(import.meta.url)('rxjs/package.json').version
console.log('RxJS', rxjs, '· Node', process.version, '· V8', process.versions.v8, '·', process.platform, process.arch)
console.log(size, 'scores per subscription ·', warmups, 'warm-ups ·', pairs, 'timed pairs per case')
console.table(rows)
