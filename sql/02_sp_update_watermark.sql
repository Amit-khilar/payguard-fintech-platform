CREATE OR ALTER PROCEDURE dbo.usp_update_watermark
    @table_name VARCHAR(100),
    @new_watermark DATETIME2(3)
AS
BEGIN
    SET NOCOUNT ON;
    UPDATE dbo.etl_watermarks
    SET last_watermark_value = @new_watermark,
        last_updated_at = SYSUTCDATETIME()
    WHERE table_name = @table_name;
END;
GO