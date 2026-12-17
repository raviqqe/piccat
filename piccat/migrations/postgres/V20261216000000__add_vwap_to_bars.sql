alter table bars
add column vwap numeric;

update bars
set
    vwap = case
        when volume = 0 then close
        else round((high + low + close) / 3, 8)
    end;

alter table bars
alter column vwap set not null;
