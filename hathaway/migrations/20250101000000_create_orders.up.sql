CREATE TABLE orders (
    id UUID PRIMARY KEY,
    symbol TEXT NOT NULL,
    side TEXT NOT NULL,
    order_type TEXT NOT NULL,
    limit_price NUMERIC,
    quantity NUMERIC NOT NULL,
    failed BOOLEAN,
    created_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX idx_orders_created_at ON orders (created_at);
