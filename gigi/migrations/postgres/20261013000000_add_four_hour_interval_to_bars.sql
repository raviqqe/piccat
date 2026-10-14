alter table bars
drop constraint bars_interval_check,
add constraint bars_interval_check check ("interval" in (
    interval '1 minute',
    interval '5 minutes',
    interval '15 minutes',
    interval '30 minutes',
    interval '1 hour',
    interval '4 hours',
    interval '1 day'
));
