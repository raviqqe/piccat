alter table order_fulfillments
alter column quantity set not null,
alter column commission set not null,
alter column commission_currency set not null;
