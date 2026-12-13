create table memories (
    id uuid primary key,
    "key" text not null,
    value text not null,
    created_at timestamptz not null,
    deleted_at timestamptz
);

create unique index memories_active_key_index
on memories ("key")
where deleted_at is null;

create index memories_active_created_at_index
on memories (created_at desc)
where deleted_at is null;
