// MIN-18 · A JavaScript reading of RxJS 7.8.2 src/internal/util/lift.ts
// https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/util/lift.ts
// Teaching names for internal behavior. Keep the source's own lift method.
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
  return source.lift(function onSubscribe(liftedSource) {
    const destination = this
    try {
      return connect(liftedSource, destination)
    } catch (error) {
      destination.error(error)
    }
  })
}
