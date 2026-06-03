create table if not exists accounts (
    id uuid primary key,
    external_account text not null unique,
    created_at timestamp not null
) strict;
