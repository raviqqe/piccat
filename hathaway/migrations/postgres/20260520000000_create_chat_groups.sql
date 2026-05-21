create table chat_groups (
    id uuid primary key,
    name text not null,
    created_at timestamptz not null
);

create unique index chat_groups_name_index
on chat_groups (name);

create table chat_messages (
    id uuid primary key,
    group_id uuid not null references chat_groups (id),
    sender text not null,
    content text not null,
    created_at timestamptz not null
);

create index chat_messages_group_id_created_at_index
on chat_messages (group_id, created_at);
