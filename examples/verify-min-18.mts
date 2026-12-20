// MIN-18 · RxJS 7.8.2 · Run with node --test examples/verify-min-18.mts
import { deepStrictEqual, notStrictEqual, strictEqual } from 'node:assert/strict'
import { test } from 'node:test'
import {
  EMPTY, filter, map, mergeMap, of, share, take,
  type MonoTypeOperatorFunction, type Observable, type Observer, type OperatorFunction, type Subject
} from 'rxjs'
import { TestScheduler } from 'rxjs/testing'

type Apple = { readonly kind: 'apple', readonly id: string, readonly grams: number }
type Fruit = Apple | { readonly kind: 'pear', readonly grams: number }

// Checked by tsc --strict, erased when Node runs the tests.
type Fits<From, To> = [From] extends [To] ? true : false
type Yes<T extends true> = T
type No<T extends false> = T

export type VarianceChecks = [
  Yes<Fits<Observable<Apple>, Observable<Fruit>>>,
  No<Fits<Observable<Fruit>, Observable<Apple>>>,
  Yes<Fits<Observer<Fruit>, Observer<Apple>>>,
  No<Fits<Observer<Apple>, Observer<Fruit>>>,
  No<Fits<Subject<Apple>, Subject<Fruit>>>,
  No<Fits<Subject<Fruit>, Subject<Apple>>>
]

export type OperatorVarianceChecks = [
  // Change only the input. Both stations promise apples.
  Yes<Fits<OperatorFunction<Fruit, Apple>, OperatorFunction<Apple, Apple>>>,
  No<Fits<OperatorFunction<Apple, Apple>, OperatorFunction<Fruit, Apple>>>,
  // Change only the output. Both stations accept fruit.
  Yes<Fits<OperatorFunction<Fruit, Apple>, OperatorFunction<Fruit, Fruit>>>,
  No<Fits<OperatorFunction<Fruit, Fruit>, OperatorFunction<Fruit, Apple>>>,
  // Change both ends at once.
  Yes<Fits<OperatorFunction<Fruit, Apple>, OperatorFunction<Apple, Fruit>>>,
  No<Fits<OperatorFunction<Apple, Fruit>, OperatorFunction<Fruit, Apple>>>,
  // Reusing the same type at both ends rules out either substitution.
  No<Fits<MonoTypeOperatorFunction<Apple>, MonoTypeOperatorFunction<Fruit>>>,
  No<Fits<MonoTypeOperatorFunction<Fruit>, MonoTypeOperatorFunction<Apple>>>
]

const a: Apple = { kind: 'apple', id: 'A', grams: 150 }
const b: Apple = { kind: 'apple', id: 'B', grams: 150 }
const weigh = (apple: Apple): number => apple.grams

// Teaching model for total, non-throwing projections and ordinary observers.
// The caller keeps the Subscription returned by the source.
const contramap = <A, B>(project: (value: A) => B) =>
  (destination: Observer<B>): Observer<A> => ({
    next: value => destination.next(project(value)),
    error: (error: unknown) => destination.error(error),
    complete: () => destination.complete()
  })

const clock = (): TestScheduler => new TestScheduler(
  (actual: unknown, expected: unknown): void => deepStrictEqual(actual, expected)
)

const isApple = (fruit: Fruit): fruit is Apple => fruit.kind === 'apple'
const sortApples: OperatorFunction<Fruit, Apple> = filter(isApple)
const firstApple: OperatorFunction<Fruit, Apple> = source$ =>
  source$.pipe(sortApples, take(1))

test('the sorter accepts mixed fruit and forwards only apples at their original times', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const p: Fruit = { kind: 'pear', grams: 180 }
    const fruit$ = cold<Fruit>('-p-a-b-|', { p, a, b })
    expectObservable(fruit$.pipe(sortApples)).toBe('---a-b-|', { a, b })
    expectSubscriptions(fruit$.subscriptions).toBe('^------!')
  })
})

test('two operators fit the same station but disconnect at different times', () => {
  const all: OperatorFunction<Apple, Fruit> = sortApples
  const first: OperatorFunction<Apple, Fruit> = firstApple
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const apples$ = cold<Apple>('-a-b-|', { a, b })
    expectObservable(apples$.pipe(all)).toBe('-a-b-|', { a, b })
    expectObservable(apples$.pipe(first)).toBe('-(a|)', { a })
    expectSubscriptions(apples$.subscriptions).toBe(['^----!', '^!'])
  })
})

test('a weight receiver accepts both apples without reconstructing either one', () => {
  notStrictEqual(a.id, b.id)
  const received: string[] = []
  const display: Observer<string> = {
    next: text => received.push(text),
    error: () => received.push('error'),
    complete: () => received.push('done')
  }
  const label = (grams: number): string => grams + ' g'
  const acceptGrams = contramap(label)(display)
  const acceptApple = contramap(weigh)(acceptGrams)
  of(a, b).subscribe(acceptApple)
  deepStrictEqual(received, ['150 g', '150 g', 'done'])
})

const fault = new Error('belt stopped')
type Trace = Array<[number, number | 'done' | Error]>

const cases: Array<{
  name: string
  source: string
  cancelAt?: number
  trace: Trace
  connection: string
}> = [
  { name: 'normal completion', source: '-a-b-|',
    trace: [[1, 150], [3, 150], [5, 'done']], connection: '^----!' },
  { name: 'empty completion', source: '---|',
    trace: [[3, 'done']], connection: '^--!' },
  { name: 'source error', source: '-a-#',
    trace: [[1, 150], [3, fault]], connection: '^--!' },
  { name: 'silent cancellation', source: '-a-b-|', cancelAt: 2,
    trace: [[1, 150]], connection: '^-!' }
]

for (const scenario of cases) {
  test('map on the source and contramap on the display agree for ' + scenario.name, () => {
    const scheduler = clock()
    const forward: Trace = []
    const backward: Trace = []
    const record = (trace: Trace): Observer<number> => ({
      next: grams => trace.push([scheduler.now(), grams]),
      error: (error: Error) => trace.push([scheduler.now(), error]),
      complete: () => trace.push([scheduler.now(), 'done'])
    })
    scheduler.run(({ cold, expectSubscriptions }) => {
      const belt$ = cold<Apple>(scenario.source, { a, b }, fault)
      const left = belt$.pipe(map(weigh)).subscribe(record(forward))
      const right = belt$.subscribe(contramap(weigh)(record(backward)))
      if (scenario.cancelAt !== undefined) {
        scheduler.schedule(() => {
          left.unsubscribe()
          right.unsubscribe()
        }, scenario.cancelAt)
      }
      expectSubscriptions(belt$.subscriptions).toBe([scenario.connection, scenario.connection])
    })
    deepStrictEqual(forward, scenario.trace)
    deepStrictEqual(backward, scenario.trace)
  })
}

test('moving the scale across share changes the work for two displays', () => {
  for (const shareWeights of [true, false]) {
    const weighed: string[] = []
    const measure = (apple: Apple): number => {
      weighed.push(apple.id)
      return weigh(apple)
    }
    const displays: string[][] = [[], []]
    clock().run(({ cold, expectSubscriptions }) => {
      const belt$ = cold<Apple>('-a-b-|', { a, b })
      const sharedApples$ = belt$.pipe(share())
      const sharedWeights$ = belt$.pipe(map(measure), share())
      for (const values of displays) {
        const display: Observer<number> = {
          next: grams => values.push(String(grams)),
          error: () => values.push('error'),
          complete: () => values.push('done')
        }
        if (shareWeights) sharedWeights$.subscribe(display)
        else sharedApples$.subscribe(contramap(measure)(display))
      }
      expectSubscriptions(belt$.subscriptions).toBe('^----!')
    })
    for (const display of displays) deepStrictEqual(display, ['150', '150', 'done'])
    deepStrictEqual(weighed, shareWeights ? ['A', 'B'] : ['A', 'A', 'B', 'B'])
  }
})

test('finishing a singleton inner leaves the belt connected to a later error', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const belt$ = cold<Apple>('10ms a 9ms b 9ms #', { a, b }, fault)
    const selected$ = belt$.pipe(mergeMap((apple, i) => i === 0 ? of(apple) : EMPTY))
    expectObservable(selected$).toBe('10ms a 19ms #', { a }, fault)
    expectObservable(belt$.pipe(take(1))).toBe('10ms (a|)', { a })
    expectSubscriptions(belt$.subscriptions).toBe(['^ 29ms !', '^ 9ms !'])
  })
})
