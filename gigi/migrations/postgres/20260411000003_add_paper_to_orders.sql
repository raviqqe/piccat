alter table orders add column paper boolean not null default true;
alter table orders alter column paper drop default;
