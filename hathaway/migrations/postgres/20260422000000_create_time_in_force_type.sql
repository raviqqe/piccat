create type time_in_force as enum (
    'day',
    'fill_or_kill',
    'immediate_or_cancel'
);
