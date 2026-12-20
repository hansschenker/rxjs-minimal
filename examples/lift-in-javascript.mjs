// MIN-18 · Node.js 24 and RxJS 7.8.2 · node examples/lift-in-javascript.mjs
// The source is cold and synchronous. Each display gets its own run.
import { deepStrictEqual, notStrictEqual, strictEqual } from 'node:assert/strict'
import { defer, flatMap, map, mergeMap, of, take, tap } from 'rxjs'
import { createOperatorSubscriber } from 'rxjs/internal/operators/OperatorSubscriber'
import { createOperatorFunction } from './operator-function.mjs'

const apples = [{ id: 'A', grams: 150 }, { id: 'B', grams: 180 }]
const runs = []
const apples$ = defer(() => {
  const delivered = []
  runs.push(delivered)
  console.log('  Conveyor starts')
  return of(...apples).pipe(tap(apple => delivered.push(apple.id)))
})

// RxJS supplies both arguments through operator.call(destination, source).
const connections = []
function connect(source, destination) {
  strictEqual(source, apples$)
  connections.push(destination)
  console.log('  connect(source, destination) runs for display', connections.length)
  const receiver = createOperatorSubscriber(destination, apple => {
    console.log('  Apple', apple.id, 'weighs', apple.grams, 'g')
    destination.next(apple.grams)
  })
  source.subscribe(receiver)
}

console.log('1. Describe the work')
const weighApples = createOperatorFunction(connect)
const weights$ = apples$.pipe(weighApples)
strictEqual(weights$.source, apples$)
strictEqual(Object.hasOwn(weights$.operator, 'call'), true)
strictEqual(typeof weights$.operator.call, 'function')
strictEqual(connections.length, 0)
strictEqual(runs.length, 0)
console.log('  Stored the source and an object with its own call method')
console.log('  No display connected. No apples delivered.')

console.log('2. Subscribe the first display for every weight')
const first = []
const subscription = weights$.subscribe({
  next: grams => first.push(grams),
  complete: () => first.push('done')
})
strictEqual(connections[0], subscription)
deepStrictEqual(first, [150, 180, 'done'])
strictEqual(subscription.closed, true)
console.log('  First display received', first)

console.log('3. Subscribe the second display for just the first weight')
const second = []
weights$.pipe(take(1)).subscribe({
  next: grams => second.push(grams),
  complete: () => second.push('done')
})
strictEqual(connections.length, 2)
notStrictEqual(connections[0], connections[1])
strictEqual(connections[1].closed, true)
deepStrictEqual(second, [150, 'done'])
deepStrictEqual(runs, [['A', 'B'], ['A']])
console.log('  Second display received', second)
console.log('  The second run stopped before B.')

// Compare with public operators. Count subscriptions inside the projection.
console.log('4. Compare the full run with flatMap and map')
strictEqual(flatMap, mergeMap)
let innerStarts = 0
const viaFlatMap = []
apples$.pipe(
  mergeMap(apple => of(apple.grams).pipe(
    tap({ subscribe: () => { innerStarts += 1 } })
  ))
).subscribe(grams => viaFlatMap.push(grams))
strictEqual(innerStarts, 2)
const viaMap = []
apples$.pipe(map(apple => apple.grams)).subscribe(grams => viaMap.push(grams))
deepStrictEqual(viaFlatMap, first.slice(0, -1))
deepStrictEqual(viaMap, viaFlatMap)
strictEqual(runs.length, 4)
console.log('  flatMap with of()', viaFlatMap, 'inner subscriptions', innerStarts)
console.log('  map()', viaMap, 'returns each weight directly')
