create table accounts (
    id smallint generated always as identity primary key,
    broker broker not null,
    external_account text not null,
    created_at timestamptz not null default now(),
    unique (broker, external_account)
);
