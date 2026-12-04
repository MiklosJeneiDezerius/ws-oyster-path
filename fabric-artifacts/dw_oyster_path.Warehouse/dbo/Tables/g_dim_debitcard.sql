CREATE TABLE [dbo].[g_dim_debitcard] (
    [debitcard_key]       VARCHAR (MAX) NULL,
    [is_current]          BIT           NULL,
    [is_active]           BIT           NULL,
    [is_deleted]          BIT           NULL,
    [observed_valid_from] DATETIME2 (6) NULL,
    [is_inferred_start]   BIT           NULL,
    [account_id]          INT           NULL,
    [valid_from]          DATETIME2 (6) NULL,
    [card_id]             INT           NULL,
    [valid_to]            DATETIME2 (6) NULL,
    [card_tier]           VARCHAR (MAX) NULL
);


GO