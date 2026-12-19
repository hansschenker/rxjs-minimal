// MIN-17 · Level C. Two projections with immediate admission and synchronous inners.
import {
  EMPTY, EmptyError, dematerialize, materialize, mergeMap, of,
  type Observable, type ObservableNotification
} from 'rxjs'
import type { Predicate, Search } from './min-16.mts'

type RecordOf<T> = ObservableNotification<T>
export type Project<T> = (event: RecordOf<T>, index: number) => Observable<RecordOf<T>>

// Keep terminal records even when no value has qualified.
export const keepMatches = <T,>(source$: Observable<T>, matches: Predicate<T>): Project<T> =>
  (event, index) => event.kind === 'N' && !matches(event.value, index, source$) ? EMPTY : of(event)

// The second index counts admitted records. At a terminal, it counts preceding matches.
export const decideFirst = <T,>(event: RecordOf<T>, index: number): Observable<RecordOf<T>> => {
  if (event.kind === 'N') return index === 0 ? of(event, { kind: 'C' } as const) : EMPTY
  if (event.kind === 'C' && index === 0) return of({ kind: 'E', error: new EmptyError() } as const)
  return of(event)
}

export const firstWithRecords: Search = <T,>(source$: Observable<T>, matches: Predicate<T>) =>
  source$.pipe(
    materialize(),
    mergeMap(keepMatches(source$, matches)),
    mergeMap(decideFirst<T>),
    dematerialize()
  )
