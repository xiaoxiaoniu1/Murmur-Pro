-- One event per effective like. Relays lease a row without holding a
-- transaction open across network I/O. Consumers use it as a receipt too.
create table like_outbox (
    event_id        uuid primary key default gen_random_uuid(),
    actor_id        bigint      not null references users (id),
    post_id         bigint      not null references posts (id),
    traceparent     text        not null default '',
    created_at      timestamptz not null default now(),
    attempts        integer     not null default 0,
    next_attempt_at timestamptz not null default now(),
    published_at    timestamptz,
    processed_at    timestamptz
);

create index like_outbox_pending_idx on like_outbox (next_attempt_at, event_id)
    where published_at is null and processed_at is null;
