// @vitest-environment happy-dom
import { act, cleanup, renderHook } from '@testing-library/react'
import { afterEach, expect, it } from 'vitest'
import { useNativeChatHoverPreview } from './use-native-chat-hover-preview'

afterEach(cleanup)

it('keeps a late preview from appearing under a different lookup key', async () => {
  const old = Promise.withResolvers<string>()
  const next = Promise.withResolvers<string>()
  const { result, rerender } = renderHook(
    ({ key }) =>
      useNativeChatHoverPreview(
        key,
        () => (key === 'old' ? 'merged' : null),
        () => (key === 'old' ? old.promise : next.promise)
      ),
    { initialProps: { key: 'old' } }
  )

  expect(result.current.state).toEqual({ status: 'ready', value: 'merged' })
  rerender({ key: 'next' })
  expect(result.current.state).toEqual({ status: 'loading' })

  await act(async () => old.resolve('merged'))
  expect(result.current.state).toEqual({ status: 'loading' })
  await act(async () => next.resolve('closed'))
  expect(result.current.state).toEqual({ status: 'ready', value: 'closed' })
})
