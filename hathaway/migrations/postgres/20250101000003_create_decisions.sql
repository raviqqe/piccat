create table decisions (
    id uuid primary key default uuidv7(),
    market_outlook text not null,
    risk_assessment text not null,
    created_at timestamptz not null default now()
);
