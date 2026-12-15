-- Existing accounts retain their key. A password account never gets a permanent key.
alter table users
    alter column token_hash drop not null,
    add column password_hash bytea,
    add constraint users_one_credential check (
        (token_hash is null) <> (password_hash is null)
        and (password_hash is null or octet_length(password_hash) = 48)
    );

comment on column users.password_hash is
    '16-byte salt followed by 32-byte Argon2id v19 hash (m=19456 KiB, t=2, p=1)';

create table sessions (
    token_hash bytea primary key,
    user_id    bigint not null references users (id) on delete cascade,
    expires_at timestamptz not null default (now() + interval '24 hours')
);

create index sessions_user_expiry_idx on sessions (user_id, expires_at);
