CREATE TABLE decisions (
    id UUID PRIMARY KEY DEFAULT uuidv7(),
    actions JSONB NOT NULL,
    market_outlook TEXT NOT NULL,
    risk_assessment TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
