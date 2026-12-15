create table drafts (
    id                bigint generated always as identity primary key,
    user_id           bigint not null references users (id),
    body              text not null check (char_length(body) between 1 and 280),
    source_ids        bigint[] not null default '{}' check (cardinality(source_ids) <= 3),
    version           integer not null default 1 check (version > 0),
    updated_at        timestamptz not null default now(),
    published_post_id bigint unique references posts (id)
);

create index drafts_open_idx on drafts (user_id, updated_at desc, id desc)
    where published_post_id is null;
