-- Create extension for UUID generation
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- Create time-partitioned logs table
-- We'll use PostgreSQL's native partitioning by timestamp
CREATE TABLE IF NOT EXISTS logs (
    id VARCHAR(255) PRIMARY KEY,
    timestamp TIMESTAMPTZ NOT NULL,
    level VARCHAR(50) NOT NULL,
    message TEXT NOT NULL,
    source VARCHAR(255),
    metadata JSONB,
    created_at TIMESTAMPTZ DEFAULT NOW()
) PARTITION BY RANGE (timestamp);

-- Create indexes on partitioned table
-- Note: Indexes need to be created on each partition individually
-- We'll create a function to handle partition creation

-- Function to create monthly partitions
CREATE OR REPLACE FUNCTION create_monthly_partition(table_name TEXT, start_date DATE)
RETURNS VOID AS $$
DECLARE
    partition_name TEXT;
    end_date DATE;
BEGIN
    partition_name := table_name || '_' || TO_CHAR(start_date, 'YYYY_MM');
    end_date := (start_date + INTERVAL '1 month')::DATE;
    
    EXECUTE format('
        CREATE TABLE IF NOT EXISTS %I PARTITION OF %I
        FOR VALUES FROM (%L) TO (%L)
    ', partition_name, table_name, start_date, end_date);
    
    -- Create indexes on the partition
    EXECUTE format('CREATE INDEX IF NOT EXISTS idx_%I_timestamp ON %I (timestamp)', partition_name, partition_name);
    EXECUTE format('CREATE INDEX IF NOT EXISTS idx_%I_level ON %I (level)', partition_name, partition_name);
    EXECUTE format('CREATE INDEX IF NOT EXISTS idx_%I_source ON %I (source)', partition_name, partition_name);
    EXECUTE format('CREATE INDEX IF NOT EXISTS idx_%I_metadata ON %I USING GIN (metadata)', partition_name, partition_name);
END;
$$ LANGUAGE plpgsql;

-- Create partitions for current month and next 2 months
SELECT create_monthly_partition('logs', DATE_TRUNC('month', CURRENT_DATE));
SELECT create_monthly_partition('logs', DATE_TRUNC('month', CURRENT_DATE) + INTERVAL '1 month');
SELECT create_monthly_partition('logs', DATE_TRUNC('month', CURRENT_DATE) + INTERVAL '2 months');

-- Create a function to automatically create partitions (can be called by a cron job)
CREATE OR REPLACE FUNCTION ensure_partitions_exist()
RETURNS VOID AS $$
DECLARE
    months_ahead INTEGER := 3;
    i INTEGER;
    partition_date DATE;
BEGIN
    FOR i IN 0..months_ahead LOOP
        partition_date := DATE_TRUNC('month', CURRENT_DATE) + (i || ' months')::INTERVAL;
        PERFORM create_monthly_partition('logs', partition_date::DATE);
    END LOOP;
END;
$$ LANGUAGE plpgsql;

-- Create a view for easy querying across all partitions
CREATE OR REPLACE VIEW logs_view AS
SELECT * FROM logs;

-- Example analytical queries view
CREATE OR REPLACE VIEW logs_analytics AS
SELECT 
    DATE_TRUNC('hour', timestamp) as hour,
    level,
    COUNT(*) as count,
    COUNT(DISTINCT source) as unique_sources
FROM logs
WHERE timestamp >= NOW() - INTERVAL '24 hours'
GROUP BY DATE_TRUNC('hour', timestamp), level
ORDER BY hour DESC, level;

