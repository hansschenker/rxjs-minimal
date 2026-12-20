// MIN-18 · A JavaScript reading of RxJS 7.8.2 src/internal/util/lift.ts
// https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/util/lift.ts
// Keep the source's lift method and supply an object with its own call method.
export function hasLift(source) {
  return typeof source?.lift === 'function'
}

export function createOperatorFunction(connect) {
  return function applyTo(source) {
    if (!hasLift(source)) {
      throw new TypeError('Unable to lift unknown Observable type')
    }
    return createObservableWithOperator(source, connect)
  }
}

function createObservableWithOperator(source, connect) {
  return source.lift({
    call(destination, liftedSource) {
      try {
        return connect(liftedSource, destination)
      } catch (error) {
        destination.error(error)
      }
    }
  })
}
