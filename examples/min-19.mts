// MIN-19 · Temporal Parameterization in RxJS 7.8.2
// These are teaching helpers built from public RxJS operations.
import { defer, filter, map, take, type MonoTypeOperatorFunction, type OperatorFunction } from 'rxjs'

export type ParameterProvider<T, P> = (value: T, index: number) => P
export type Parameterization<T, P> = () => ParameterProvider<T, P>

// Both earlier timings supply a reader that can be called before any input.
export type Snapshot<P> = () => () => P

export function atDefinition<P>(provide: () => P): Snapshot<P> {
  const parameter = provide()
  return () => () => parameter
}

export function perSubscription<P>(provide: () => P): Snapshot<P> {
  return () => {
    const parameter = provide()
    return () => parameter
  }
}

export function perValue<T, P>(provide: ParameterProvider<T, P>): Parameterization<T, P> {
  return () => provide
}

// Prepare one reader for each subscription to this stage.
// The operator built with that reader decides when to call it.
export function parameterize<T, P, R>(
  prepare: Parameterization<T, P>,
  build: (readParameter: ParameterProvider<T, P>) => OperatorFunction<T, R>
): OperatorFunction<T, R> {
  return source => defer(() => {
    const readParameter = prepare()
    const operator = build(readParameter)
    return source.pipe(operator)
  })
}

export type Apple = { readonly id: string, readonly grams: number }

export function keepAtLeast(minimum: Parameterization<Apple, number>): MonoTypeOperatorFunction<Apple> {
  return parameterize(minimum, readMinimum =>
    filter((apple, index) => apple.grams >= readMinimum(apple, index))
  )
}

export function marginAbove(minimum: Parameterization<Apple, number>): OperatorFunction<Apple, number> {
  return parameterize(minimum, readMinimum =>
    map((apple, index) => apple.grams - readMinimum(apple, index))
  )
}

// take(0) can finish without opening the source. The count must be ready first.
export function takeWithCount<T>(prepare: Snapshot<number>): MonoTypeOperatorFunction<T> {
  return source => defer(() => {
    const readCount = prepare()
    return source.pipe(take(readCount()))
  })
}
