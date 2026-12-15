-- Fail before dropping any credentials if password-only accounts still exist.
alter table users alter column token_hash set not null;
drop table sessions;
alter table users drop constraint users_one_credential, drop column password_hash;
