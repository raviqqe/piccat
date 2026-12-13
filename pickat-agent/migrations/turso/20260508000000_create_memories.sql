create table if not exists memories (
    id text primary key,
    "key" text not null,
    value text not null,
    created_at text not null,
    deleted_at text
) strict;

create unique index if not exists memories_active_key_index
on memories ("key")
where deleted_at is null;

create index if not exists memories_active_created_at_index
on memories (created_at desc)
where deleted_at is null;
