create table if not exists accounts (
    id uuid primary key,
    broker text not null check (broker in ('interactive_brokers')),
    external_account text not null unique,
    created_at timestamp not null
) strict;
