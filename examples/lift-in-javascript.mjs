// MIN-18 · Node.js 24 and RxJS 7.8.2 · node examples/lift-in-javascript.mjs
// We use one internal RxJS helper to follow map in this version of the library.
import { deepStrictEqual, strictEqual } from 'node:assert/strict'
import { defer, flatMap, map, mergeMap, of, tap } from 'rxjs'
import { createOperatorSubscriber } from 'rxjs/internal/operators/OperatorSubscriber'
import { createOperatorFunction } from './operator-function.mjs'

// The part of map's initializer that is specific to weighing apples.
function connect(source, destination) {
  const receiver = createOperatorSubscriber(destination, apple => {
    destination.next(apple.grams)
  })
  source.subscribe(receiver)
}

// The cold conveyor starts once per subscription. It delivers synchronously.
const apples = [{ id: 'A', grams: 150 }, { id: 'B', grams: 180 }]
let starts = 0
const apples$ = defer(() => {
  starts += 1
  console.log('  Conveyor starts')
  return of(...apples)
})

console.log('1. Create the operator function')
const weighApples = createOperatorFunction(connect)
console.log('2. Apply it to the source')
const weights$ = apples$.pipe(weighApples)
strictEqual(starts, 0)
strictEqual(weights$.source, apples$)
strictEqual(typeof weights$.operator, 'function')

console.log('3. Subscribe the first display')
const weights = []
const connection = weights$.subscribe(grams => {
  console.log('  Display receives', grams, 'g')
  weights.push(grams)
})
deepStrictEqual(weights, [150, 180])
strictEqual(connection.closed, true)

console.log('4. Subscribe another display to the same description')
const second = []
weights$.subscribe(grams => second.push(grams))
deepStrictEqual(second, weights)
strictEqual(starts, 2)

// Compare with public RxJS. Count subscriptions inside the projection.
console.log('5. Compare two public RxJS operators')
strictEqual(flatMap, mergeMap)
let innerStarts = 0
const viaFlatMap = []
apples$.pipe(
  mergeMap(apple => of(apple.grams).pipe(
    tap({ subscribe: () => { innerStarts += 1 } })
  ))
).subscribe(grams => viaFlatMap.push(grams))
deepStrictEqual(viaFlatMap, weights)
strictEqual(innerStarts, 2)

const viaMap = []
apples$.pipe(map(apple => apple.grams)).subscribe(grams => viaMap.push(grams))
deepStrictEqual(viaMap, weights)
strictEqual(starts, 4)
console.log('  flatMap with of()', viaFlatMap, 'inner subscriptions', innerStarts)
console.log('  map()', viaMap, 'returns each weight directly')
