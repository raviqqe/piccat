-- TODO Use the `uuidv7` function on Postgres 18.
create table decisions (
    id uuid primary key,
    market_outlook text not null,
    risk_assessment text not null,
    created_at timestamptz not null default now()
);
