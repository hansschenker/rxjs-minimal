// MIN-12 · The same two descriptions run in the semantic tests and the benchmark.
import { EMPTY, filter, mergeMap, of, type Observable } from 'rxjs'

export type Select = (scores$: Observable<number>) => Observable<number>

const passes = (score: number): boolean => score >= 60
const keepPosition = (_score: number, index: number): boolean => index % 2 === 0

export const selectNative: Select = scores$ =>
  scores$.pipe(filter(passes), filter(keepPosition))

// Level A. Each stage counts its own inputs. All inners finish synchronously.
export const selectWithMergeMap: Select = scores$ =>
  scores$.pipe(
    mergeMap(score => passes(score) ? of(score) : EMPTY),
    mergeMap((score, index) => keepPosition(score, index) ? of(score) : EMPTY)
  )
