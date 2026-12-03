SELECT 'S', now()::timestamptz(0), queryid, calls, round(total_exec_time::numeric, 1), round(mean_exec_time::numeric, 3), rows,
  left(regexp_replace(query, '\s+', ' ', 'g'), 220)
  FROM pg_stat_statements WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
  ORDER BY total_exec_time DESC LIMIT 30;
