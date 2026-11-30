import { useEffect, useEffectEvent, useState } from 'react'

export type HoverPreviewState<T> =
  | { status: 'loading' }
  | { status: 'ready'; value: T }
  | { status: 'failed' }

/** Paints a cached answer at once, then refreshes it. A null key disables the lookup. */
export function useNativeChatHoverPreview<T>(
  key: string | null,
  read: () => T | null,
  load: () => Promise<T | null>
): { state: HoverPreviewState<T>; retry: () => void } {
  const [attempt, setAttempt] = useState(0)
  const initialState = (): HoverPreviewState<T> => {
    const cached = key === null ? null : read()
    return cached ? { status: 'ready', value: cached } : { status: 'loading' }
  }
  const [result, setResult] = useState(() => ({ key, state: initialState() }))
  if (result.key !== key) {
    setResult({ key, state: initialState() })
  }
  const startLoad = useEffectEvent(load)
  useEffect(() => {
    if (key === null) {
      return
    }
    let cancelled = false
    const finish = (state: HoverPreviewState<T>): void => {
      if (!cancelled) {
        setResult({ key, state })
      }
    }
    startLoad().then(
      (value) => finish(value ? { status: 'ready', value } : { status: 'failed' }),
      () => finish({ status: 'failed' })
    )
    return () => {
      cancelled = true
    }
  }, [key, attempt])
  return {
    state: result.state,
    retry: () => {
      setResult({ key, state: { status: 'loading' } })
      setAttempt((value) => value + 1)
    }
  }
}
