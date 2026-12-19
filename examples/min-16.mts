// MIN-16 · Predicate supplied, no default. All state belongs to a subscription.
import {
  EmptyError, Observable, Subscriber, filter, first, last, take, takeLast, throwIfEmpty
} from 'rxjs'

export type Predicate<T> = (value: T, index: number, source$: Observable<T>) => boolean
export type Search = <T>(source$: Observable<T>, matches: Predicate<T>) => Observable<T>
export const passes = (score: number): boolean => score >= 60

export const firstByName: Search = (source$, matches) => source$.pipe(first(matches))
export const lastByName: Search = (source$, matches) => source$.pipe(last(matches))

// filter supplies the index. The enclosing function supplies the original source.
export const firstByComposition: Search = (source$, matches) => source$.pipe(
  filter((value, index) => matches(value, index, source$)), take(1), throwIfEmpty()
)

export const lastByComposition: Search = (source$, matches) => source$.pipe(
  filter((value, index) => matches(value, index, source$)), takeLast(1), throwIfEmpty()
)

// Implementation experiment using the deprecated Subscriber constructor in 7.8.2.
// Both searches have the same connection, error and cancellation rules.
type Rules<T> = { next: (value: T) => void, complete: () => void }

export const withReceiver = <T,>(
  source$: Observable<T>, makeRules: (destination: Subscriber<T>) => Rules<T>
): Observable<T> => new Observable<T>(destination => {
  const rules = makeRules(destination)
  const upstream = new Subscriber<T>({
    next(value) {
      try {
        rules.next(value)
      } catch (error) {
        destination.error(error)
      }
    },
    error: (error: unknown) => destination.error(error),
    complete: rules.complete
  })
  destination.add(upstream)
  source$.subscribe(upstream)
})

export const firstWithReceiver: Search = (source$, matches) =>
  withReceiver(source$, destination => {
    let index = 0
    let found = false
    return {
      next(value) {
        // A nested value still reaches the predicate while the first is in delivery.
        if (!matches(value, index++, source$) || found) return
        found = true
        destination.next(value)
        destination.complete()
      },
      complete: () => found ? destination.complete() : destination.error(new EmptyError())
    }
  })

export const lastWithReceiver: Search = <T,>(source$: Observable<T>, matches: Predicate<T>) =>
  withReceiver(source$, destination => {
    let index = 0
    // A match can itself be undefined.
    let latest: { value: T } | undefined
    return {
      next(value) {
        if (matches(value, index++, source$)) latest = { value }
      },
      complete() {
        if (!latest) return destination.error(new EmptyError())
        destination.next(latest.value)
        destination.complete()
      }
    }
  })
