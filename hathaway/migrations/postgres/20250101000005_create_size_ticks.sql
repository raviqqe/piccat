create table size_ticks (
    symbol text not null,
    type text not null,
    value bigint not null check (value >= 0),
    created_at timestamptz not null,
    primary key (symbol, created_at)
);

create index size_ticks_symbol_type_created_at_index
on size_ticks (symbol, type, created_at desc);
