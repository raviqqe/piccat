alter table orders
add column time_in_force text not null default 'fill_or_kill';
