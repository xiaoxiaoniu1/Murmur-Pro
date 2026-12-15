import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import {
  cleanup,
  fireEvent,
  render,
  screen,
} from '@testing-library/react'
import { createMemoryRouter, RouterProvider } from 'react-router'
import { afterEach, expect, test, vi } from 'vitest'
import { getSession } from '../../lib/api'
import { Welcome } from './Welcome'

afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
  localStorage.clear()
})

function setup(answer: object) {
  const router = createMemoryRouter(
    [
      { path: '/welcome', Component: Welcome },
      { path: '/', element: <p>Home</p> },
    ],
    { initialEntries: ['/welcome'] },
  )
  const fetch = vi.fn().mockResolvedValue(Response.json(answer))
  vi.stubGlobal('fetch', fetch)
  const client = new QueryClient()
  client.setQueryData(['drafts', 'old'], { body: 'Private' })
  render(
    <QueryClientProvider client={client}>
      <RouterProvider router={router} />
    </QueryClientProvider>,
  )
  return { fetch, client }
}

test.each([true, false])(
  'password session on registration=%s clears old data, never persists the password',
  async (joining) => {
    const session = {
      handle: 'alice',
      token: 'temporary',
      session: true,
    }
    const { fetch, client } = setup({ id: 3, ...session })
    if (!joining) fireEvent.click(screen.getByText('Sign in'))
    fireEvent.change(screen.getByLabelText(/handle/i), {
      target: { value: 'alice' },
    })
    const password = '  a long phrase  '
    fireEvent.change(screen.getByLabelText(/password/i), {
      target: { value: password },
    })
    fireEvent.click(
      screen.getByText(
        joining ? 'Create account' : 'Sign in with password',
      ),
    )
    await screen.findByText('Home')
    const [url, init] = fetch.mock.calls[0]
    expect(url).toBe(joining ? '/api/users' : '/api/login')
    expect(JSON.parse(init.body)).toEqual({ handle: 'alice', password })
    expect(getSession()).toEqual(session)
    expect(client.getQueryData(['drafts', 'old'])).toBeUndefined()
  },
)

test('leaving password blank still creates a classic key and shows it once', async () => {
  const { fetch } = setup({
    handle: 'alice',
    token: 'legacy-key',
    id: 3,
  })
  fireEvent.change(screen.getByLabelText(/handle/i), {
    target: { value: 'alice' },
  })
  fireEvent.click(screen.getByText('Create account'))
  await screen.findByText('legacy-key')
  expect(JSON.parse(fetch.mock.calls[0][1].body)).toEqual({
    handle: 'alice',
  })
})

test('a legacy key is verified by /me', async () => {
  const { fetch } = setup({ handle: 'alice', id: 3 })
  fireEvent.change(screen.getByLabelText('Your key'), {
    target: { value: 'legacy-key' },
  })
  fireEvent.click(screen.getByText('Use key'))
  await screen.findByText('Home')
  const [url, init] = fetch.mock.calls[0]
  expect(url).toBe('/api/me')
  expect(init.headers.get('Authorization')).toBe('Bearer legacy-key')
  expect(getSession()).toEqual({ handle: 'alice', token: 'legacy-key' })
})
