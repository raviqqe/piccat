create type security_type as enum ('future', 'option', 'stock');

create type option_right as enum ('call', 'put');

alter table contracts
add column security_type security_type not null default 'stock',
add column last_trading_day date,
add column strike numeric check (strike > 0),
add column option_right option_right,
add column multiplier numeric check (multiplier > 0),
add column trading_class text check (trading_class <> ''),
add check (
    (security_type = 'stock') = (last_trading_day is null)
    and (security_type = 'option') = (strike is not null)
    and (security_type = 'option') = (option_right is not null)
    and (security_type = 'stock') = (multiplier is null)
    and (security_type = 'stock') = (trading_class is null)
),
drop constraint contracts_symbol_currency_exchange_key,
add unique nulls not distinct (
    symbol,
    currency,
    exchange,
    security_type,
    last_trading_day,
    strike,
    option_right,
    multiplier,
    trading_class
);

alter table contracts
alter column security_type drop default;
