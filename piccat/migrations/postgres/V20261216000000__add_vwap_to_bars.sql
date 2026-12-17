alter table bars
add column vwap numeric;

update bars
set vwap = round((high + low + close) / 3, 8);

alter table bars
alter column vwap set not null;
