CREATE TABLE [dbo].[g_dim_customer] (
    [is_unknown]             BIT           NULL,
    [customer_id]            INT           NULL,
    [mailing_house_number]   INT           NULL,
    [permanent_city]         VARCHAR (MAX) NULL,
    [is_deleted]             BIT           NULL,
    [is_inferred_start]      BIT           NULL,
    [permanent_street]       VARCHAR (MAX) NULL,
    [valid_from]             DATETIME2 (6) NULL,
    [mailing_country]        VARCHAR (MAX) NULL,
    [billing_street]         VARCHAR (MAX) NULL,
    [billing_city]           VARCHAR (MAX) NULL,
    [mailing_street]         VARCHAR (MAX) NULL,
    [permanent_house_number] INT           NULL,
    [billing_postal_code]    INT           NULL,
    [first_name]             VARCHAR (MAX) NULL,
    [is_current]             BIT           NULL,
    [billing_house_number]   INT           NULL,
    [permanent_country]      VARCHAR (MAX) NULL,
    [observed_valid_from]    DATETIME2 (6) NULL,
    [mailing_city]           VARCHAR (MAX) NULL,
    [billing_country]        VARCHAR (MAX) NULL,
    [last_name]              VARCHAR (MAX) NULL,
    [valid_to]               DATETIME2 (6) NULL,
    [mailing_postal_code]    INT           NULL,
    [customer_key]           VARCHAR (MAX) NULL,
    [permanent_postal_code]  INT           NULL
);


GO