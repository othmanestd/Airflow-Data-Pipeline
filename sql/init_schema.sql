-- Initialize source and analytics schemas

-- Source tables (simulating POS system)
CREATE TABLE IF NOT EXISTS raw_sales (
    sale_id VARCHAR(50) PRIMARY KEY,
    sale_date DATE NOT NULL,
    sale_time TIME NOT NULL,
    store_id VARCHAR(10) NOT NULL,
    store_name VARCHAR(100),
    region VARCHAR(50),
    product_id VARCHAR(10) NOT NULL,
    product_name VARCHAR(100),
    category VARCHAR(50),
    quantity INTEGER NOT NULL,
    unit_price DECIMAL(10,2) NOT NULL,
    total_amount DECIMAL(10,2) NOT NULL,
    channel VARCHAR(20),
    payment_method VARCHAR(20),
    customer_id VARCHAR(20)
);

-- Analytics tables (Gold layer)
CREATE TABLE IF NOT EXISTS daily_store_summary (
    summary_date DATE NOT NULL,
    store_id VARCHAR(10) NOT NULL,
    store_name VARCHAR(100),
    total_revenue DECIMAL(12,2),
    transaction_count INTEGER,
    unique_customers INTEGER,
    avg_basket_size DECIMAL(10,2),
    top_category VARCHAR(50),
    online_pct DECIMAL(5,2),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (summary_date, store_id)
);

CREATE TABLE IF NOT EXISTS daily_product_summary (
    summary_date DATE NOT NULL,
    product_id VARCHAR(10) NOT NULL,
    product_name VARCHAR(100),
    category VARCHAR(50),
    units_sold INTEGER,
    revenue DECIMAL(12,2),
    avg_price DECIMAL(10,2),
    unique_buyers INTEGER,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (summary_date, product_id)
);

-- Indexes for performance
CREATE INDEX IF NOT EXISTS idx_raw_sales_date ON raw_sales(sale_date);
CREATE INDEX IF NOT EXISTS idx_raw_sales_store ON raw_sales(store_id, sale_date);

-- Insert sample check
SELECT 'Schema initialized successfully' AS status;
