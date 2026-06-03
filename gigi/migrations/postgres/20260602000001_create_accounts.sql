create table accounts (
    id uuid primary key default uuidv7(),
    external_account text not null unique,
    created_at timestamptz not null default now()
);
