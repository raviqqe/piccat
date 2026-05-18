create table if not exists news_articles (
    id text primary key,
    provider text not null,
    headline text not null,
    body text not null,
    published_at text not null,
    created_at text not null
) strict;

create index if not exists news_articles_created_at_index
on news_articles (created_at);
