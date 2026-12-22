-- =============================================================================
-- Operational monitoring - read-only common user for the Oracle exporter
-- Run as SYSDBA connected to the CDB root:
--   sqlplus sys/<pwd>@//racdb-scan.<subnet>.<vcn>.oraclevcn.com:1521/<cdb-service> as sysdba @19-create-monitoring-user.sql
--
-- The exporter (docker/docker-compose.oracle-exporter.yml) runs the queries in
-- monitoring/oracle-exporter/xstream-metrics.toml as this user. It can read
-- dictionary and gv$ views only; it cannot read or change application data.
-- =============================================================================

SET VERIFY OFF
ACCEPT mon_pwd CHAR PROMPT 'Password for c##cdc_monitor: ' HIDE

CREATE USER c##cdc_monitor IDENTIFIED BY "&mon_pwd" CONTAINER=ALL;
GRANT CREATE SESSION      TO c##cdc_monitor CONTAINER=ALL;
-- dba_*/gv$ views (XStream, AQ, instances, SGA). Keep comments off the statement line:
-- SQL*Plus silently drops a statement whose ';' is followed by a comment.
GRANT SELECT_CATALOG_ROLE TO c##cdc_monitor CONTAINER=ALL;

-- Let the user see data for all containers when querying from the root
ALTER USER c##cdc_monitor SET CONTAINER_DATA = ALL CONTAINER = CURRENT;

-- Quick check (as c##cdc_monitor):
--   SELECT inst_id, capture_name, state FROM gv$xstream_capture;
--   SELECT inst_id, server_name,  state FROM gv$xstream_outbound_server;

-- Remove:
--   DROP USER c##cdc_monitor CASCADE;
