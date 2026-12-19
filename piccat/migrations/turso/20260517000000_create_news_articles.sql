create table if not exists news_articles (
    id text primary key,
    contract_id integer references contracts(id),
    provider text not null,
    headline text not null,
    body text not null,
    published_at text not null,
    created_at text not null
) strict;

create index if not exists news_articles_contract_id_created_at_index
on news_articles (contract_id, created_at);
