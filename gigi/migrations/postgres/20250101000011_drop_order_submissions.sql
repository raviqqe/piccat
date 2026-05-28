alter table order_fulfillments drop constraint order_fulfillments_order_id_fkey;
alter table order_fulfillments add constraint order_fulfillments_order_id_fkey
foreign key (order_id) references orders (id);

alter table order_failures drop constraint order_failures_order_id_fkey;
alter table order_failures add constraint order_failures_order_id_fkey
foreign key (order_id) references orders (id);

drop table order_submissions;
