drop table memories;

create table memories (
    id uuid primary key,
    agent text not null,
    "key" text not null,
    value text not null,
    created_at timestamptz not null,
    deleted_at timestamptz
);

create unique index memories_active_agent_key_index
on memories (agent, "key")
where deleted_at is null;

create index memories_active_agent_created_at_index
on memories (agent, created_at desc)
where deleted_at is null;
