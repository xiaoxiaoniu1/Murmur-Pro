import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import {
  cleanup,
  fireEvent,
  render,
  screen,
  waitFor,
} from '@testing-library/react'
import { createMemoryRouter, RouterProvider } from 'react-router'
import { afterEach, expect, test, vi } from 'vitest'
import { setSession } from '../../lib/api'
import { Studio } from './Studio'

afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
  localStorage.clear()
})

const draft = {
  id: 12,
  body: 'Not published yet',
  version: 2,
  source_ids: [],
  updated_at: '2026-12-15T00:00:00Z',
  published_post_id: null,
}

const source = { id: 3, handle: 'bob', body: 'A public post' }
const suggestion = {
  body: 'One idea',
  reason: 'A different angle',
  sources: [source],
}

function studio() {
  const router = createMemoryRouter([{ path: '/', Component: Studio }])
  setSession({ handle: 'alice', token: 'secret' })
  const fetch = vi
    .fn()
    .mockResolvedValueOnce(Response.json({ drafts: [draft] }))
  vi.stubGlobal('fetch', fetch)
  render(
    <QueryClientProvider client={new QueryClient()}>
      <RouterProvider router={router} />
    </QueryClientProvider>,
  )
  return fetch
}

const button = (name: string) => screen.getByRole('button', { name })
const edit = (value: string) =>
  fireEvent.change(screen.getByLabelText('Draft text'), {
    target: { value },
  })
const ask = () => {
  fireEvent.change(screen.getByLabelText('Topic'), {
    target: { value: 'Go tasks' },
  })
  fireEvent.click(button('Ask AI'))
}

test('reopen, edit, then explicitly confirm the exact saved version', async () => {
  const fetch = studio()
    .mockResolvedValueOnce(Response.json({ ...draft, sources: [] }))
    .mockResolvedValueOnce(
      Response.json({ ...draft, version: 3, body: 'Revision' }),
    )
    .mockResolvedValueOnce(
      Response.json({
        drafts: [{ ...draft, version: 3, body: 'Revision' }],
      }),
    )
    .mockResolvedValueOnce(Response.json({ id: 911 }))
    .mockResolvedValueOnce(Response.json({ drafts: [] }))
  fireEvent.click(await screen.findByText(draft.body))
  await screen.findByDisplayValue(draft.body)
  edit('Revision')
  expect(screen.queryByText('Review post')).toBeNull()
  fireEvent.click(button('Save draft'))
  await screen.findByText('Private draft · v3')
  expect(fetch.mock.calls[2][0]).toBe('/api/drafts/12')
  expect(fetch.mock.calls[2][1].method).toBe('PUT')
  expect(JSON.parse(fetch.mock.calls[2][1].body)).toEqual({
    body: 'Revision',
    version: 2,
    source_ids: [],
  })
  await waitFor(() =>
    expect(button('Review post').matches(':disabled')).toBe(false),
  )
  fireEvent.click(button('Review post'))
  expect(fetch).toHaveBeenCalledTimes(4)
  fireEvent.click(button('Confirm & publish'))
  await screen.findByText('Your saved drafts will appear here.')
  expect(fetch.mock.calls[4][0]).toBe('/api/drafts/12/publish')
  expect(JSON.parse(fetch.mock.calls[4][1].body)).toEqual({
    version: 3,
  })
})

test('a version conflict keeps the unsaved text and prevents publication', async () => {
  studio()
    .mockResolvedValueOnce(Response.json({ ...draft, sources: [] }))
    .mockResolvedValueOnce(
      Response.json({ error: 'changed elsewhere' }, { status: 409 }),
    )
    .mockResolvedValueOnce(
      Response.json({
        drafts: [{ ...draft, version: 3, body: 'Remote' }],
      }),
    )
  fireEvent.click(await screen.findByText(draft.body))
  await screen.findByDisplayValue(draft.body)
  edit('My local edit')
  fireEvent.click(button('Save draft'))
  expect((await screen.findByRole('alert')).textContent).toContain(
    'changed elsewhere',
  )
  await screen.findByText('Remote')
  expect(screen.getByDisplayValue('My local edit')).toBeTruthy()
  expect(screen.queryByText('Review post')).toBeNull()
})

test('ideas are opt-in, never replace edits automatically and keep their sources on save', async () => {
  const fetch = studio()
    .mockResolvedValueOnce(Response.json(suggestion))
    .mockResolvedValueOnce(
      Response.json({
        ...draft,
        id: 13,
        body: suggestion.body,
        version: 1,
        source_ids: [3],
      }),
    )
    .mockResolvedValueOnce(Response.json({ drafts: [] }))
  await screen.findByText(draft.body)
  edit('Personal notes')
  expect(fetch).toHaveBeenCalledTimes(1)
  ask()
  await screen.findByText('A public post')
  expect(JSON.parse(fetch.mock.calls[1][1].body)).toEqual({
    topic: 'Go tasks',
  })
  expect(screen.getByDisplayValue('Personal notes')).toBeTruthy()
  vi.stubGlobal(
    'confirm',
    vi.fn().mockReturnValueOnce(false).mockReturnValueOnce(true),
  )
  fireEvent.click(button('Use suggestion'))
  expect(screen.getByDisplayValue('Personal notes')).toBeTruthy()
  fireEvent.click(button('Use suggestion'))
  fireEvent.click(button('Save draft'))
  await screen.findByText('Private draft · v1')
  expect(JSON.parse(fetch.mock.calls[2][1].body)).toEqual({
    body: suggestion.body,
    source_ids: [3],
  })
  expect(fetch.mock.calls.map((c) => c[0])).toEqual([
    '/api/drafts',
    '/api/ideas',
    '/api/drafts',
    '/api/drafts',
  ])
})

test('agent search is opt-in and returns a suggestion without saving or publishing', async () => {
  const fetch = studio().mockResolvedValueOnce(
    Response.json(suggestion),
  )
  await screen.findByText(draft.body)
  edit('Private text')
  const agent = screen.getByLabelText('Use Agent search')
  fireEvent.click(agent)
  expect(screen.getByText(/up to 8 matching public posts/)).toBeTruthy()
  expect(fetch).toHaveBeenCalledTimes(1)
  ask()
  await screen.findByText('A public post')
  expect(JSON.parse(fetch.mock.calls[1][1].body)).toEqual({
    topic: 'Go tasks',
    mode: 'agent',
  })
  expect(screen.getByDisplayValue('Private text')).toBeTruthy()
  fireEvent.click(agent)
  expect(screen.queryByText('Use suggestion')).toBeNull()
  expect(fetch).toHaveBeenCalledTimes(2)
})

test('AI unavailable leaves manual editing available and counts Unicode code points', async () => {
  studio().mockResolvedValueOnce(
    Response.json({ error: 'AI unavailable' }, { status: 503 }),
  )
  await screen.findByText(draft.body)
  ask()
  await screen.findByText('AI unavailable')
  edit('🐱'.repeat(281))
  expect(button('Save draft').matches(':disabled')).toBe(true)
  edit('🐱'.repeat(280))
  expect(button('Save draft').matches(':disabled')).toBe(false)
})
