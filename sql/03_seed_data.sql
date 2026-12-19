INSERT INTO dbo.src_merchants (merchant_id, merchant_name, business_category, mdr_rate, risk_tier, settlement_account_last4)
VALUES
('MERC_IND_001', 'Zomato Express Kitchens', 'Food Delivery', 0.0150, 'LOW', '8841'),
('MERC_IND_002', 'UrbanStyle Fashion Pvt Ltd', 'E-Commerce', 0.0180, 'LOW', '3920'),
('MERC_IND_003', 'QuickMed Pharmacy Online', 'Healthcare', 0.0125, 'LOW', '7104'),
('MERC_IND_004', 'MetroRide Mobility Services', 'Transport', 0.0140, 'MEDIUM', '5519'),
('MERC_IND_005', 'ElectroHub Gadgets Store', 'Electronics', 0.0200, 'HIGH', '9023');

INSERT INTO dbo.etl_watermarks (table_name, watermark_column, last_watermark_value)
VALUES
('dbo.partner_bank_clearing', 'clearing_received_timestamp', '1900-01-01 00:00:00.000'),
('dbo.src_merchants', 'updated_at', '1900-01-01 00:00:00.000');
GO