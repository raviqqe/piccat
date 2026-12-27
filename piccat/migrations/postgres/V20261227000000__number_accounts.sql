alter table accounts rename column id to uuid;

alter table accounts
add column id smallint generated always as identity;

alter table orders rename column account to account_uuid;

alter table orders
add column account smallint;

update orders
set account = accounts.id
from accounts
where accounts.uuid = orders.account_uuid;

alter table orders
alter column account set not null,
drop column account_uuid;

alter table accounts
drop column uuid,
add primary key (id);

alter table orders
add foreign key (account) references accounts(id);

create index orders_account_created_at_index on orders (account, created_at);
