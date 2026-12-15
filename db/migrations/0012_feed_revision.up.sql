-- New identities and every follow change get distinct revisions, even after reseeding.
create sequence feed_revision_seq;
alter table users add column feed_revision bigint not null default nextval('feed_revision_seq');
