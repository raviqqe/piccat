begin;

create table new_contracts (
    id integer primary key autoincrement,
    symbol text not null check (symbol = upper(symbol)),
    currency text not null check (currency in ('CAD', 'EUR', 'JPY', 'USD')),
    exchange text not null check (exchange = upper(exchange)),
    security_type text not null check (
        security_type in ('future', 'option', 'stock')
    ),
    expiry text,
    strike text,
    option_right text check (option_right in ('call', 'put')),
    multiplier text,
    trading_class text,
    created_at timestamp not null default (datetime('now')),
    check (
        (security_type = 'stock') = (expiry is null)
        and (security_type = 'option') = (strike is not null)
        and (security_type = 'option') = (option_right is not null)
        and (security_type = 'stock') = (multiplier is null)
        and (security_type = 'stock') = (trading_class is null)
    )
) strict;

insert into new_contracts (
    id, symbol, currency, exchange, security_type, created_at
)
select
    id,
    symbol,
    currency,
    exchange,
    'stock' as security_type,
    created_at
from contracts;

drop table contracts;

alter table new_contracts rename to contracts;

create unique index contracts_value_index on contracts (
    symbol,
    currency,
    exchange,
    security_type,
    coalesce(expiry, ''),
    coalesce(strike, ''),
    coalesce(option_right, ''),
    coalesce(multiplier, ''),
    coalesce(trading_class, '')
);

commit;
