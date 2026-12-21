import { toast } from './toast'

// What the API answers with.
export type Me = { id: number; handle: string; session?: boolean }
export type Post = {
  id: number
  handle: string
  body: string
  created_at: string
  likes: number
  liked: boolean
}
export type Page = { posts: Post[]; next_cursor: number | null }
export type Profile = {
  handle: string
  joined: string
  followers: number
  following: number
  posts: number
  followed_by_me: boolean
}
export type Note = {
  id: number
  kind: 'like'
  actor: string
  post_id: number
  created_at: string
  unread: boolean
  body: string // of the post that was liked
}
export type Notes = {
  notifications: Note[]
  next_cursor: number | null
}

// The key and whose it is, kept together: the app never has to ask.
type Session = { token: string; handle: string; session?: boolean }
export const sessionKey = 'pulsefeed.v1.session'
export function getSession(): Session | null {
  return JSON.parse(localStorage.getItem(sessionKey) ?? 'null')
}
export const setSession = (session: Session) =>
  localStorage.setItem(sessionKey, JSON.stringify(session))
function forgetSession() {
  localStorage.removeItem(sessionKey)
  location.replace('/welcome') // a fresh start: no cache, no stream
}

export async function signOut() {
  const current = getSession()
  if (current?.session) {
    try {
      await request(
        '/logout',
        { method: 'POST', signal: AbortSignal.timeout(5000) },
        0,
      )
    } catch (error) {
      if (!(error instanceof ApiError && error.status === 401)) {
        window.alert(
          'Signing out here. Could not confirm that the server revoked this session.',
        )
      }
    }
  }
  if (current?.token === getSession()?.token) forgetSession()
}

export class ApiError extends Error {
  status: number
  constructor(status: number, message: string) {
    super(message)
    this.status = status
  }
}

export const sleep = (ms: number) =>
  new Promise((resolve) => setTimeout(resolve, ms))

// request calls the API under /api, the app's own address, with the
// token. It turns {"error": "…"} into an ApiError.
export async function request<T>(
  path: string,
  { json, ...init }: RequestInit & { json?: unknown } = {},
  waits = 2,
): Promise<T> {
  const headers = new Headers(init.headers)
  const token = getSession()?.token
  if (token) headers.set('Authorization', `Bearer ${token}`)
  if (json !== undefined) {
    headers.set('Content-Type', 'application/json')
    init.body = JSON.stringify(json)
  }
  const res = await fetch(`/api${path}`, { ...init, headers })
  if (token !== getSession()?.token) throw new Error('Account changed.')
  if (token && res.status === 401) forgetSession()
  if (res.status === 429 && waits > 0) {
    // Out of tokens: wait as long as the server says, then go again.
    // Twice at most; after that the screen says so.
    const wait = Number(res.headers.get('Retry-After')) || 1
    toast(`Busy moment. Trying again in ${wait}s.`)
    await sleep(wait * 1000)
    if (token !== getSession()?.token)
      throw new Error('Account changed.')
    return request(path, { json, ...init }, waits - 1)
  }
  if (!res.ok) {
    const { error } = await res.json().catch(() => ({}))
    throw new ApiError(res.status, error ?? res.statusText)
  }
  return res.status === 204 ? (undefined as T) : res.json()
}
