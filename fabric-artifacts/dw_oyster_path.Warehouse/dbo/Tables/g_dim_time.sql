CREATE TABLE [dbo].[g_dim_time] (
    [hour_number]   INT           NULL,
    [time_key]      INT           NULL,
    [minute_number] INT           NULL,
    [time_of_day]   DATETIME2 (6) NULL,
    [second_number] INT           NULL
);


GO