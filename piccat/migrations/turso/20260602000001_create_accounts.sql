create table if not exists accounts (
    id integer primary key autoincrement,
    broker text not null check (broker in ('interactive_brokers')),
    external_account text not null,
    created_at timestamp not null,
    unique (broker, external_account)
) strict;
