alter table orders
add column time_in_force time_in_force not null default 'fill_or_kill';
alter table orders alter column time_in_force drop default;
