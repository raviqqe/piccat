alter table news_articles add column contract_id integer references contracts (
    id
);

create index if not exists news_articles_contract_id_created_at_index
on news_articles (contract_id, created_at);
