CREATE TABLE [dbo].[g_fct_account_tier_daily_snapshot] (
    [debitcard_key]                 VARCHAR (MAX) NULL,
    [account_key]                   VARCHAR (MAX) NULL,
    [snapshot_date]                 DATE          NULL,
    [has_full_30_day_source_window] BIT           NULL,
    [calculated_spending_tier]      VARCHAR (MAX) NULL,
    [customer_lookup_status]        VARCHAR (MAX) NULL,
    [customer_key]                  VARCHAR (MAX) NULL,
    [upgrade_candidate]             BIT           NULL,
    [date_key]                      INT           NULL,
    [actual_card_tier]              VARCHAR (MAX) NULL,
    [account_id]                    INT           NULL,
    [rolling_30_day_spend]          FLOAT (53)    NULL,
    [actual_card_status]            VARCHAR (MAX) NULL,
    [downgrade_candidate]           BIT           NULL,
    [alignment_status]              VARCHAR (MAX) NULL
);


GO