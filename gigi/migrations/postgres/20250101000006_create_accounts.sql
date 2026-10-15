create table accounts (
    id uuid primary key default uuidv4(),
    broker broker not null,
    external_account text not null,
    created_at timestamptz not null default now(),
    unique (broker, external_account)
);
