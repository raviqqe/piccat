create table if not exists chat_groups (
    id text primary key,
    name text not null,
    created_at text not null
) strict;

create unique index if not exists chat_groups_name_index
on chat_groups (name);

create table if not exists chat_messages (
    id text primary key,
    group_id text not null references chat_groups (id),
    sender text not null,
    content text not null,
    created_at text not null
) strict;

create index if not exists chat_messages_group_id_created_at_index
on chat_messages (group_id, created_at);
