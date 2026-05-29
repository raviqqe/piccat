create table order_fulfillments_new (
    order_id uuid primary key references orders (id),
    price text not null,
    quantity text not null,
    commission text not null,
    commission_currency text not null,
    created_at timestamp not null
) strict;

insert into order_fulfillments_new
(order_id, price, quantity, commission, commission_currency, created_at)
select
    order_id,
    price,
    quantity,
    commission,
    commission_currency,
    created_at
from order_fulfillments;

drop table order_fulfillments;

alter table order_fulfillments_new rename to order_fulfillments;

create index if not exists order_fulfillments_created_at_index
on order_fulfillments (
    created_at
);
