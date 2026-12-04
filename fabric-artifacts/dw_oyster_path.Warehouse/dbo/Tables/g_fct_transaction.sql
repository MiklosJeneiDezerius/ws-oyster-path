CREATE TABLE [dbo].[g_fct_transaction] (
    [account_key]            VARCHAR (MAX) NULL,
    [meta_load_timestamp]    DATETIME2 (6) NULL,
    [time_key]               INT           NULL,
    [date_key]               INT           NULL,
    [transaction_id_raw]     INT           NULL,
    [amount]                 FLOAT (53)    NULL,
    [transaction_id]         INT           NULL,
    [customer_lookup_status] VARCHAR (MAX) NULL,
    [transaction_timestamp]  DATETIME2 (6) NULL,
    [customer_key]           VARCHAR (MAX) NULL,
    [customer_id]            INT           NULL,
    [account_lookup_status]  VARCHAR (MAX) NULL,
    [account_id]             INT           NULL,
    [meta_source_file]       VARCHAR (MAX) NULL,
    [meta_batch_timestamp]   DATETIME2 (6) NULL,
    [account_id_raw]         INT           NULL
);


GO