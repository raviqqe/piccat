drop table memories;

create table if not exists memories (
    id text primary key,
    agent text not null,
    "key" text not null,
    value text not null,
    created_at text not null,
    deleted_at text
) strict;

create unique index if not exists memories_active_agent_key_index
on memories (agent, "key")
where deleted_at is null;

create index if not exists memories_active_agent_created_at_index
on memories (agent, created_at desc)
where deleted_at is null;
