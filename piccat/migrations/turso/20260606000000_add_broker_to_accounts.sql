alter table accounts
add column broker text not null default 'interactive_brokers'
check (broker in ('interactive_brokers'));
