DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'hookgrid_ro') THEN
    CREATE ROLE hookgrid_ro WITH LOGIN PASSWORD 'readonly_pass';
  END IF;
END
$$;

ALTER ROLE hookgrid_ro SET default_transaction_read_only = on;

GRANT CONNECT ON DATABASE hookgrid TO hookgrid_ro;
GRANT USAGE ON SCHEMA public TO hookgrid_ro;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO hookgrid_ro;

ALTER DEFAULT PRIVILEGES FOR ROLE hookgrid IN SCHEMA public
  GRANT SELECT ON TABLES TO hookgrid_ro;
