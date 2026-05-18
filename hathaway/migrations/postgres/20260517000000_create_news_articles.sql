create table news_articles (
    id uuid primary key,
    provider text not null,
    headline text not null,
    body text not null,
    published_at timestamptz not null,
    created_at timestamptz not null
);

create index news_articles_created_at_index
on news_articles (created_at);
