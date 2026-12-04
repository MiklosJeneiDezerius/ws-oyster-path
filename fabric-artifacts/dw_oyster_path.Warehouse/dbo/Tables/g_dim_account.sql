CREATE TABLE [dbo].[g_dim_account] (
    [is_unknown]          BIT           NULL,
    [is_current]          BIT           NULL,
    [account_key]         VARCHAR (MAX) NULL,
    [customer_id]         INT           NULL,
    [is_deleted]          BIT           NULL,
    [observed_valid_from] DATETIME2 (6) NULL,
    [is_inferred_start]   BIT           NULL,
    [account_id]          INT           NULL,
    [valid_from]          DATETIME2 (6) NULL,
    [valid_to]            DATETIME2 (6) NULL
);


GO