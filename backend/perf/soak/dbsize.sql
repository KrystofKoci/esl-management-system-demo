SELECT 'D', now()::timestamptz(0), datname, pg_database_size(datname), age(datfrozenxid) FROM pg_database ORDER BY datname;
