--- Author -astha(as1671)
CREATE TABLE IF NOT EXISTS email_ticker_subscription (
    id              SERIAL PRIMARY KEY,
    email           TEXT        NOT NULL,
    ticker          TEXT        NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (email, ticker)          -- prevent duplicate subscriptions
);

-- index for fast lookups by email or ticker
CREATE INDEX IF NOT EXISTS idx_ets_email  ON email_ticker_subscription (email);
CREATE INDEX IF NOT EXISTS idx_ets_ticker ON email_ticker_subscription (ticker);

-- Seed Data  (4 users × 5 tickers = 20 rows)
-- Tickers sourced from Alpha Vantage news-sentiment &
-- institutional-holdings endpoints

INSERT INTO email_ticker_subscription (email, ticker) VALUES

    -- analyst1
    ('as1671@duke.edu', 'IBM'),
    ('as1671@duke.edu', 'MSFT'),
    ('as1671@duke.edu', 'NVDA'),
    ('as1671@duke.edu', 'TSLA'),
    ('as1671@duke.edu', 'AMZN'),

    ('tim.force@duke.edu', 'GOOGL'),
    ('tim.force@duke.edu', 'META'),
    ('tim.force@duke.edu', 'NFLX'),
    ('tim.force@duke.edu', 'AMD'),
    ('tim.force@duke.edu', 'AAPL'),

    ('ananya.singh@duke.edu', 'JPM'),
    ('qananya.singh@duke.edu', 'GS'),
    ('qananya.singh@duke.edu', 'BAC'),
    ('ananya.singh@duke.edu', 'MS'),
    ('ananya.singh@duke.edu', 'NVDA'),

    ('vinodhini.rajasekhar@duke.edu', 'TSLA'),
    ('vinodhini.rajasekhar@duke.edu', 'AMZN'),
    ('vinodhini.rajasekhar@duke.edu', 'MSFT'),
    ('vinodhini.rajasekhar@duke.edu', 'CRM'),
    ('vinodhini.rajasekhar@duke.edu', 'INTC')

ON CONFLICT (email, ticker) DO NOTHING;

-- verification query 


SELECT
    email,
    COUNT(*)            AS ticker_count,
    STRING_AGG(ticker, ', ' ORDER BY ticker) AS tickers
FROM email_ticker_subscription
GROUP BY email
ORDER BY email;
