# PulseFeed on the web

The PulseFeed web client uses React and TypeScript. Vite builds the
static files that nginx serves alongside the API.

## Run it

```sh
make up                # the whole system, no seed required
make web               # build into web/dist, served on :18088
make web-dev           # or: http://localhost:15173, with hot reload
```

Until `make web` has run, `web/dist` is empty and port 18088 answers
404. A new build needs no restart of nginx.

Create an account or, if you already ran `make seed` on a disposable
database, use the key `seed-token-N` for `userN`. Seeding clears existing
posts, accounts, drafts and sessions. A password
of 15–128 characters gives you a 24-hour session. Leave it blank when
joining to receive a permanent key. Save that key before continuing.

In **Studio**, save a private draft and reopen it under **Recent drafts**.
Choose **Review post** to check the saved text, then **Confirm & publish**
to post it. Only **Ask AI** sends the topic and recent public posts to the
configured model. Suggestions need your approval, and the list of sources
stays private. Writing and publishing work without a model.

`npm test -- --run` runs the tests once, `npm run lint` and
`npm run build` check the rest, `npm run format` formats.

## How it is organised

```
src/
  main.tsx            the query client and the router
  routes.tsx          every route, in one place
  index.css           Tailwind, the design tokens, four small classes
  lib/                no React here
    api.ts            request(), the session, ApiError, response types
    stream.ts         reads GET /live: a parser, and reconnects
    toast.ts          a tiny store for toasts
    time.ts           "3 hr. ago"
  components/
    Layout.tsx        navigation, the right rail, the Live line
    Settings.tsx      theme and sign out
    ui/               Avatar, Notice, More, Toasts
  features/
    auth/             welcome, sign up, sign in
    studio/           private drafts, optional AI suggestions, review and publish
    feed/             home, composer, posts and likes
    profile/          profile, follow, who to follow
    notifications/    the list and the unread count
    live/             the stream, turned into cache updates
```

## Decisions, and why

- **One origin.** The app calls `/api/…`. Vite proxies these requests
  to `http://127.0.0.1:18080`. Docker maps host port 18088 to nginx
  port 8088, where nginx serves the files and proxies API requests.
- **The stream is `fetch`, not `EventSource`**, because `EventSource`
  can't send the bearer token. `lib/stream.ts` parses the events,
  waits 1, 2, 4… up to 30 s after a break (or what `Retry-After`
  says), and sends `Last-Event-ID` to get what it missed.
- **The stream feeds the cache, so nothing polls.** A like moves the
  badge, the post's count and shows a toast. A post by someone you
  follow adds to an "N new posts" pill instead of moving the page.
- **The key and its handle are kept together**, so the shell never
  waits to know who you are. The browser stores the session under
  `pulsefeed.v1.session` and the theme under `pulsefeed.theme`.
- **Rate limits are 60 requests a minute.** Reads stay fresh for a
  minute, nothing refetches on window focus, 4xx answers are not
  retried, and a 429 waits for `Retry-After` twice, saying so
  quietly; after that the screen shows the error.
- **Likes are optimistic and not refetched.** The worker adds likes up
  once a second and reads may come from a replica, so a refetch right
  after a like would show the old count. A failed like is put back.
- **Follow shows what you asked for while it's sent** (TanStack
  Query's "via the UI" way), then refetches: follower counts are
  written at once, and your own reads go to the primary.
- **Tokens, not `dark:`.** Colours are theme variables; dark mode
  gives them other values. Components use `bg-paper`, `text-mute`…
- **Long class lists** break over lines inside the string; a style
  used everywhere on one element is a class in `index.css` (`.btn`,
  `.field`, `.bar`); anything bigger is a component, as Tailwind's
  docs suggest.
- **No avatars from the internet**: `Avatar` draws a pattern from the
  handle. The font is Inter, bundled by Fontsource.
