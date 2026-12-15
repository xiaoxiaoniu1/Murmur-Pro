import {
  useMutation,
  useQuery,
  useQueryClient,
} from '@tanstack/react-query'
import { Globe, LockKeyhole, Plus, Sparkles } from 'lucide-react'
import { useState } from 'react'
import { Link, useBeforeUnload, useBlocker } from 'react-router'
import { Failed } from '../../components/ui/Notice'
import { ApiError, getSession, request } from '../../lib/api'
import { ago } from '../../lib/time'
import { toast } from '../../lib/toast'

type Source = { id: number; handle: string; body: string }
type Idea = { body: string; reason: string; sources: Source[] }
type Draft = {
  id: number
  body: string
  source_ids: number[]
  version: number
  updated_at: string
  published_post_id: number | null
}

export function Studio() {
  const client = useQueryClient()
  const me = getSession()?.handle
  const key = ['drafts', me]
  const list = useQuery({
    queryKey: key,
    queryFn: ({ signal }) =>
      request<{ drafts: Draft[] }>('/drafts', { signal }),
    staleTime: 0,
    gcTime: 0,
  })
  async function refreshDrafts() {
    await client.cancelQueries({ queryKey: key })
    await client.invalidateQueries({ queryKey: key })
  }

  // The editor is a snapshot. A list refresh must never overwrite local edits.
  const [saved, setSaved] = useState<Draft>()
  const [body, setBody] = useState('')
  const [sources, setSources] = useState<Source[]>([])
  const [review, setReview] = useState(false)
  const ids = sources.map((s) => s.id)
  const dirty =
    body !== (saved?.body ?? '') ||
    ids.join() !== (saved?.source_ids ?? []).join()
  const left = 280 - [...body].length

  function replace(draft?: Draft, refs: Source[] = []) {
    setSaved(draft)
    setBody(draft?.body ?? '')
    setSources(refs)
    setReview(false)
  }

  const open = useMutation({
    mutationFn: (id: number) =>
      request<Draft & { sources: Source[] }>(`/drafts/${id}`),
    onSuccess: (draft) => {
      if (draft.published_post_id) {
        toast('This draft has already been published.')
        client.invalidateQueries({ queryKey: key })
      } else {
        replace(draft, draft.sources ?? [])
      }
    },
  })
  const save = useMutation({
    mutationFn: () =>
      request<Draft>(saved ? `/drafts/${saved.id}` : '/drafts', {
        method: saved ? 'PUT' : 'POST',
        json: { body, source_ids: ids, version: saved?.version },
      }),
    onSuccess: (draft) => {
      setSaved(draft)
      setBody(draft.body)
      toast(`Draft saved · v${draft.version}`)
    },
    onSettled: refreshDrafts,
  })
  const publish = useMutation({
    mutationFn: ({ id, version }: Draft) =>
      request<{ id: number }>(`/drafts/${id}/publish`, {
        method: 'POST',
        json: { version },
      }),
    onSuccess: (post) => {
      replace()
      toast(`Published post #${post.id}`)
      client.invalidateQueries({ queryKey: ['posts', '@' + me] })
      client.invalidateQueries({ queryKey: ['user', me] })
    },
    onSettled: refreshDrafts,
  })
  const busy = open.isPending || save.isPending || publish.isPending
  const error = open.error ?? save.error ?? publish.error
  const conflict = error instanceof ApiError && error.status === 409

  function resetErrors() {
    open.reset()
    save.reset()
    publish.reset()
  }
  function canReplace() {
    if (dirty && !window.confirm('Discard unsaved changes?'))
      return false
    resetErrors()
    return true
  }
  useBlocker(
    () =>
      dirty && !window.confirm('Leave without saving your changes?'),
  )
  useBeforeUnload((event) => {
    if (dirty && getSession()?.handle === me) event.preventDefault()
  })

  return (
    <>
      <header className="bar flex items-center justify-between">
        <h1>Studio</h1>
        <button
          className="btn-quiet flex items-center gap-1"
          disabled={busy}
          onClick={() => canReplace() && replace()}
        >
          <Plus size={15} aria-hidden />
          New draft
        </button>
      </header>
      <fieldset
        disabled={busy}
        className="min-w-0 space-y-3 border-b border-line p-4"
      >
        <p className="flex items-center gap-1.5 text-sm text-mute">
          {review ? (
            <Globe size={14} aria-hidden />
          ) : (
            <LockKeyhole size={14} aria-hidden />
          )}
          {review
            ? `Review v${saved?.version} · Public post by @${me}`
            : 'Private draft'}
          {!review && saved && ` · v${saved.version}`}
          {!review && dirty && ' · Unsaved'}
        </p>

        {review ? (
          <p className="whitespace-pre-wrap wrap-anywhere">{body}</p>
        ) : (
          <textarea
            aria-label="Draft text"
            placeholder="Start with a thought…"
            className="field field-sizing-content min-h-28 resize-none border-0 px-0 text-base"
            value={body}
            onChange={(e) => setBody(e.target.value)}
          />
        )}

        {sources.length > 0 && (
          <details className="text-sm text-mute">
            <summary className="cursor-pointer">
              Sources ({sources.length}) · For your review only
            </summary>
            <References sources={sources} />
            {!review && (
              <button
                className="mt-2 underline"
                onClick={() => setSources([])}
              >
                Remove sources
              </button>
            )}
          </details>
        )}
        {review && (
          <p className="text-sm text-mute">
            Only your draft text will be published.
          </p>
        )}
        {error && (
          <p role="alert" className="text-sm text-accent-ink">
            {error.message}
            {conflict &&
              ' Reopen the draft below to load the latest version.'}
          </p>
        )}

        <div className="flex flex-wrap items-center justify-end gap-2">
          {review && saved ? (
            <>
              <button
                className="btn-quiet"
                onClick={() => {
                  resetErrors()
                  setReview(false)
                }}
              >
                Back to edit
              </button>
              <button
                className="btn"
                disabled={conflict}
                onClick={() => publish.mutate(saved)}
              >
                {publish.isPending
                  ? 'Publishing…'
                  : 'Confirm & publish'}
              </button>
            </>
          ) : (
            <>
              <span
                className={`mr-auto text-sm tabular-nums ${left < 0 ? 'text-accent-ink' : 'text-mute'}`}
              >
                {left}
              </span>
              {saved && !dirty ? (
                <button
                  className="btn"
                  onClick={() => {
                    resetErrors()
                    setReview(true)
                  }}
                >
                  Review post
                </button>
              ) : (
                <button
                  className="btn"
                  disabled={
                    !body.trim() || left < 0 || !dirty || conflict
                  }
                  onClick={() => save.mutate()}
                >
                  {save.isPending ? 'Saving…' : 'Save draft'}
                </button>
              )}
            </>
          )}
        </div>
      </fieldset>

      {!review && (
        <Inspiration
          key={saved?.id ?? 'new'}
          disabled={busy}
          onUse={(idea) => {
            if (!canReplace()) return
            setBody(idea.body)
            setSources(idea.sources)
          }}
        />
      )}

      <section>
        <h2 className="px-4 pt-4 text-sm font-semibold">
          Recent drafts
        </h2>
        {list.isError && (
          <Failed error={list.error} retry={list.refetch} />
        )}
        {list.isPending && (
          <p className="p-4 text-sm text-mute">Loading…</p>
        )}
        {list.data && !list.data.drafts?.length && (
          <p className="px-4 py-2 text-sm text-mute">
            Your saved drafts will appear here.
          </p>
        )}
        {list.data?.drafts?.map((draft) => (
          <button
            key={draft.id}
            disabled={busy}
            className="mt-1 flex w-full min-w-0 items-center gap-3 px-4 py-3 text-sm
              hover:bg-hover aria-current:bg-hover"
            aria-current={saved?.id === draft.id}
            onClick={() => canReplace() && open.mutate(draft.id)}
          >
            <span className="flex-1 truncate text-left">
              {draft.body}
            </span>
            <span className="text-xs text-mute">
              v{draft.version} · {ago(draft.updated_at)}
            </span>
          </button>
        ))}
      </section>
    </>
  )
}

function Inspiration({
  disabled,
  onUse,
}: {
  disabled: boolean
  onUse: (idea: Idea) => void
}) {
  const [topic, setTopic] = useState('')
  const [agent, setAgent] = useState(false)
  const idea = useMutation({
    mutationFn: () =>
      request<Idea>(
        '/ideas',
        {
          method: 'POST',
          json: {
            topic: topic.trim(),
            mode: agent ? 'agent' : undefined,
          },
        },
        0,
      ),
  })
  const tooLong = [...topic.trim()].length > 120
  return (
    <section className="space-y-3 border-b border-line p-4 text-sm">
      <h2 className="flex items-center gap-2 font-semibold">
        <Sparkles size={16} className="text-accent-ink" aria-hidden />{' '}
        AI inspiration
      </h2>
      <label className="flex items-center gap-2">
        <input
          type="checkbox"
          className="size-4 accent-accent"
          checked={agent}
          disabled={idea.isPending}
          onChange={(e) => {
            setAgent(e.target.checked)
            idea.reset()
          }}
        />
        Use Agent search
      </label>
      <p className="text-xs leading-relaxed text-mute">
        {agent
          ? 'Asking AI sends your topic to the model. It can search twice and read up to 8 matching public posts by you or people you follow.'
          : 'Asking AI sends your topic, up to 12 feed posts and 4 of your recent public posts to the model.'}{' '}
        Your draft stays private.
      </p>
      <form
        className="flex gap-2"
        onSubmit={(e) => {
          e.preventDefault()
          idea.mutate()
        }}
      >
        <input
          aria-label="Topic"
          placeholder="What’s on your mind?"
          className="field min-w-0"
          value={topic}
          disabled={idea.isPending}
          required
          onChange={(e) => {
            setTopic(e.target.value)
            idea.reset()
          }}
        />
        <button
          className="btn shrink-0"
          disabled={!topic.trim() || tooLong || idea.isPending}
        >
          {idea.isPending ? 'Thinking…' : 'Ask AI'}
        </button>
      </form>
      {(tooLong || idea.error) && (
        <p role="alert" className="text-accent-ink">
          {tooLong ? 'Use up to 120 characters.' : idea.error?.message}
        </p>
      )}
      {idea.data && (
        <div className="space-y-3 rounded-xl bg-hover p-4 wrap-anywhere">
          <p className="whitespace-pre-wrap">{idea.data.body}</p>
          <p className="text-mute">{idea.data.reason}</p>
          <References sources={idea.data.sources} />
          <button
            className="btn-quiet bg-paper"
            disabled={disabled}
            onClick={() => onUse(idea.data)}
          >
            Use suggestion
          </button>
        </div>
      )}
    </section>
  )
}

function References({ sources }: { sources: Source[] }) {
  return sources.map((source) => (
    <blockquote
      key={source.id}
      className="mt-2 border-l-2 border-accent pl-3 text-sm wrap-anywhere"
    >
      <Link
        className="font-medium text-accent-ink hover:underline"
        to={`/u/${source.handle}`}
      >
        @{source.handle}
      </Link>
      <span className="text-xs text-mute"> #{source.id}</span>
      <p className="mt-1">{source.body}</p>
    </blockquote>
  ))
}
