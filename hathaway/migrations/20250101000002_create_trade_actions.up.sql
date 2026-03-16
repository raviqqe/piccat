CREATE TABLE trade_actions (
    id UUID PRIMARY KEY DEFAULT uuidv7(),
    decision_id UUID NOT NULL REFERENCES decisions (id),
    symbol TEXT NOT NULL,
    side TEXT NOT NULL,
    order_type TEXT NOT NULL,
    limit_price NUMERIC,
    quantity NUMERIC NOT NULL,
    rationale TEXT NOT NULL,
    confidence NUMERIC NOT NULL
);

CREATE INDEX trade_actions_decision_id_index ON trade_actions (decision_id);
