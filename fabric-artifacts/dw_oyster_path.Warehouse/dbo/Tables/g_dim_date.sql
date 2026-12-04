CREATE TABLE [dbo].[g_dim_date] (
    [date_key]         INT  NULL,
    [calendar_quarter] INT  NULL,
    [calendar_date]    DATE NULL,
    [day_of_month]     INT  NULL,
    [is_weekend]       BIT  NULL,
    [iso_weekday]      INT  NULL,
    [calendar_year]    INT  NULL,
    [month_number]     INT  NULL
);


GO