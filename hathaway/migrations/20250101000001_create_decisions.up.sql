CREATE TABLE decisions (
    id BIGSERIAL PRIMARY KEY,
    actions JSONB NOT NULL,
    market_outlook TEXT NOT NULL,
    risk_assessment TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
