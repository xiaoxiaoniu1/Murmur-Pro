import { useQueryClient } from '@tanstack/react-query'
import { useState, type FormEvent } from 'react'
import { useNavigate } from 'react-router'
import { request, setSession, type Me } from '../../lib/api'

type Account = Me & { token: string }

export function Welcome() {
  const navigate = useNavigate()
  const client = useQueryClient()
  const [joining, setJoining] = useState(true)
  const [account, setAccount] = useState<Account>()
  const [copied, setCopied] = useState(false)
  const [pending, setPending] = useState(false)
  const [error, setError] = useState('')

  // Passwords stay out of the query cache. Only persist the returned session.
  async function submit(e: FormEvent<HTMLFormElement>) {
    e.preventDefault()
    if (pending) return
    const data = new FormData(e.currentTarget)
    const token = String(data.get('token') ?? '').trim()
    const handle = String(data.get('handle') ?? '').trim()
    const password = String(data.get('password') ?? '')
    setError('')
    setPending(true)
    try {
      const user = data.has('token')
        ? {
            ...(await request<Me>('/me', {
              headers: { Authorization: `Bearer ${token}` },
            })),
            token,
          }
        : await request<Account>(joining ? '/users' : '/login', {
            method: 'POST',
            json: password ? { handle, password } : { handle },
          })
      client.clear()
      setSession({
        handle: user.handle,
        token: user.token,
        session: user.session,
      })
      if (joining && !data.has('token') && !user.session)
        setAccount(user)
      else navigate('/', { replace: true })
    } catch (err) {
      setError(
        err instanceof Error ? err.message : 'Could not sign in.',
      )
    } finally {
      setPending(false)
    }
  }

  return (
    <main
      className="mx-auto grid min-h-dvh max-w-4xl content-center
        items-center gap-12 px-6 py-16 lg:grid-cols-2 lg:gap-20"
    >
      <header>
        <p className="text-5xl font-semibold tracking-tight lg:text-6xl">
          PulseFeed<span className="text-accent-ink">.</span>
        </p>
        <p className="mt-4 max-w-xs text-lg text-mute">
          Short posts from a few people you follow, and a quiet word
          when someone likes yours.
        </p>
      </header>

      {account ? (
        <section className="space-y-4">
          <h1 className="text-lg font-semibold">
            Welcome, @{account.handle}
          </h1>
          <p className="text-sm text-mute">
            This key is your only way back in. Keep it somewhere safe.
            It is shown only once.
          </p>
          <code
            className="block rounded-lg border border-line p-3 text-sm
              break-all"
          >
            {account.token}
          </code>
          <div className="flex gap-3">
            <button
              className="btn-quiet"
              onClick={async () => {
                await navigator.clipboard.writeText(account.token)
                setCopied(true)
              }}
            >
              {copied ? 'Copied' : 'Copy key'}
            </button>
            <button
              className="btn"
              onClick={() => navigate('/', { replace: true })}
            >
              Continue
            </button>
          </div>
        </section>
      ) : (
        <fieldset disabled={pending} className="space-y-6">
          <div className="flex gap-2 rounded-full bg-hover p-1">
            {['Join PulseFeed', 'Sign in'].map((title, i) => (
              <button
                key={title}
                aria-pressed={joining === (i === 0)}
                className="flex-1 rounded-full py-2 text-sm font-medium text-mute
                  aria-pressed:bg-paper aria-pressed:text-ink aria-pressed:shadow-xs"
                onClick={() => {
                  setJoining(i === 0)
                  setError('')
                }}
              >
                {title}
              </button>
            ))}
          </div>
          <form
            key={String(joining)}
            onSubmit={submit}
            className="space-y-4 text-sm"
          >
            <label className="block">
              <span className="text-mute">
                {joining ? 'Pick a handle' : 'Handle'}
              </span>
              <input
                name="handle"
                required
                autoComplete="username"
                autoCapitalize="none"
                spellCheck={false}
                placeholder="your_name"
                className="field mt-1"
              />
            </label>
            <label className="block">
              <span className="text-mute">
                Password{joining && ' (optional)'}
              </span>
              <input
                name="password"
                type="password"
                required={!joining}
                autoComplete={
                  joining ? 'new-password' : 'current-password'
                }
                className="field mt-1"
              />
            </label>
            {joining && (
              <p className="text-xs leading-relaxed text-mute">
                Use 15–128 characters, or leave blank to create a
                permanent key instead.
              </p>
            )}
            <button className="btn w-full">
              {joining ? 'Create account' : 'Sign in with password'}
            </button>
          </form>

          <form
            onSubmit={submit}
            className="space-y-3 border-t border-line pt-6 text-sm"
          >
            <h2 className="font-medium">Have a key?</h2>
            <div className="flex gap-2">
              <label className="flex-1">
                <span className="sr-only">Your key</span>
                <input
                  name="token"
                  required
                  type="password"
                  autoComplete="off"
                  placeholder="Paste it here"
                  className="field"
                />
              </label>
              <button className="btn-quiet">Use key</button>
            </div>
          </form>
          {error && (
            <p
              role="alert"
              className="text-sm text-accent-ink first-letter:uppercase"
            >
              {error}
            </p>
          )}
        </fieldset>
      )}
    </main>
  )
}
