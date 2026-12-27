\set ON_ERROR_STOP on
BEGIN;
\ir ddl/01_raw.sql
RESET search_path;
\ir ddl/02_staging.sql
\ir ddl/03_warehouse.sql
CALL staging.run_etl();
COMMIT;
