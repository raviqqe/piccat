alter table accounts add column broker broker
not null default 'interactive_brokers';
alter table accounts alter column broker drop default;
alter table accounts drop constraint accounts_external_account_key;
alter table accounts add unique (broker, external_account);
