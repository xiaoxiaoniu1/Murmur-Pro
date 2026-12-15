import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { StrictMode } from 'react'
import { createRoot } from 'react-dom/client'
import { RouterProvider } from 'react-router'
import './index.css'
import { ApiError, sessionKey } from './lib/api'
import { router } from './routes'

const client = new QueryClient({
  defaultOptions: {
    queries: {
      // 60 requests a minute is the budget. The stream says what
      // changed, so a read stays good for a minute, and coming back
      // to the tab is no reason to ask again.
      staleTime: 60_000,
      refetchOnWindowFocus: false,
      // A 4xx won't get better by asking again.
      retry: (n, e) =>
        n < 2 && !(e instanceof ApiError && e.status < 500),
    },
  },
})

// Changing account in another tab must also discard this editor and stream.
window.addEventListener('storage', (event) => {
  if (event.key === sessionKey || event.key === null) location.reload()
})

createRoot(document.getElementById('root')!).render(
  <StrictMode>
    <QueryClientProvider client={client}>
      <RouterProvider router={router} />
    </QueryClientProvider>
  </StrictMode>,
)
