create table price_ticks (
    symbol text not null,
    type text not null,
    value numeric not null,
    created_at timestamptz not null,
    primary key (symbol, created_at)
);

create index price_ticks_symbol_type_created_at_index
on price_ticks (symbol, type, created_at desc);
