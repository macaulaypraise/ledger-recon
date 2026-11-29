-- 004_chart_of_accounts.sql
-- Minimal NGN chart of accounts for a collections + payouts platform.
--
--   charge.success   Dr assets:<provider>:clearing (net)   Dr expenses:provider_fees (fee)   Cr liabilities:customer_funds (gross)
--   refund           Dr liabilities:customer_funds         Cr assets:<provider>:clearing
--   payout initiate  Dr liabilities:customer_funds         Cr liabilities:payouts_in_flight
--   payout success   Dr liabilities:payouts_in_flight      Cr assets:<provider>:clearing
--   payout failed    reversal of the initiation
--   payout reversed  Dr assets:<provider>:clearing         Cr liabilities:customer_funds   (after success)
--   settlement       Dr assets:bank:settlement             Cr assets:<provider>:clearing

INSERT INTO accounts (code, name, type, currency, allow_overdraft) VALUES
    ('assets:paystack:clearing',      'Funds held at Paystack',         'asset',     'NGN', true),
    ('assets:flutterwave:clearing',   'Funds held at Flutterwave',      'asset',     'NGN', true),
    ('assets:bank:settlement',        'Settlement bank account',        'asset',     'NGN', false),
    ('expenses:provider_fees',        'Payment provider fees',          'expense',   'NGN', false),
    ('liabilities:customer_funds',    'Customer funds owed',            'liability', 'NGN', false),
    ('liabilities:payouts_in_flight', 'Payouts sent, not yet final',    'liability', 'NGN', false),
    ('liabilities:suspense',          'Suspense (unexplained items)',   'liability', 'NGN', true),
    ('equity:capital',                'Owner capital',                  'equity',    'NGN', false);
