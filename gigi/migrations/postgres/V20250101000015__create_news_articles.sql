create table news_articles (
    id uuid primary key,
    contract_id integer references contracts (id),
    provider text not null,
    headline text not null,
    body text not null,
    published_at timestamptz not null,
    created_at timestamptz not null
);

create index news_articles_contract_id_created_at_index
on news_articles (contract_id, created_at);
