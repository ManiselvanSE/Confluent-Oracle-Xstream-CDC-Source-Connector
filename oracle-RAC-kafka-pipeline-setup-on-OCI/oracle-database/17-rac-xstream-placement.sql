-- =============================================================================
-- RAC failover lab - Where is XStream running right now?
-- Run as SYSDBA (or c##xstrmadmin) connected to the CDB root, not the PDB:
--   sqlplus sys/<pwd>@//racdb-scan.<subnet>.<vcn>.oraclevcn.com:1521/<cdb-service> as sysdba @17-rac-xstream-placement.sql
--
-- Run it before, during and after each failover scenario in docs/RAC-FAILOVER-LAB.md.
-- On RAC, the XStream capture process and outbound server run on the instance that
-- owns the XStream queue. The queue's service (SYS$SYS.Q$_XOUT_*) runs on that
-- same instance, which is why the connector connects through SCAN with that service name.
-- =============================================================================

SET LINESIZE 220 PAGESIZE 100
COLUMN instance_name FORMAT A14
COLUMN host_name     FORMAT A30
COLUMN status        FORMAT A10
COLUMN queue         FORMAT A40
COLUMN queue_table   FORMAT A40
COLUMN name          FORMAT A40
COLUMN network_name  FORMAT A90
COLUMN capture_name  FORMAT A18
COLUMN server_name   FORMAT A12
COLUMN state         FORMAT A40

PROMPT
PROMPT === 1. RAC instances ===
SELECT inst_id, instance_name, host_name, status, TO_CHAR(startup_time,'YYYY-MM-DD HH24:MI:SS') startup_time
FROM   gv$instance
ORDER  BY inst_id;

PROMPT
PROMPT === 2. XStream queue ownership (capture + outbound follow OWNER_INSTANCE) ===
SELECT q.owner || '.' || q.name           AS queue,
       qt.owner || '.' || qt.queue_table  AS queue_table,
       qt.owner_instance,
       qt.primary_instance,
       qt.secondary_instance
FROM   dba_capture c
JOIN   dba_queues q        ON q.owner = c.queue_owner AND q.name = c.queue_name
JOIN   dba_queue_tables qt ON qt.owner = q.owner AND qt.queue_table = q.queue_table
WHERE  c.capture_name = 'CONFLUENT_XOUT1';

PROMPT
PROMPT === 3. Capture and outbound server: configured status ===
SELECT 'CAPTURE' component, capture_name name, status FROM dba_capture WHERE capture_name = 'CONFLUENT_XOUT1'
UNION ALL
SELECT 'OUTBOUND', server_name, status FROM dba_xstream_outbound WHERE server_name = 'XOUT'
UNION ALL
SELECT 'APPLY', apply_name, status FROM dba_apply WHERE apply_name = 'XOUT';

PROMPT
PROMPT === 4. Capture process: which instance is it running on, and is it making progress? ===
SELECT inst_id, capture_name, state, total_messages_captured,
       TO_CHAR(capture_message_create_time,'HH24:MI:SS') last_captured_change
FROM   gv$xstream_capture
WHERE  capture_name = 'CONFLUENT_XOUT1';

PROMPT
PROMPT === 5. Outbound server: which instance is it running on, and is the connector attached? ===
SELECT inst_id, server_name, state, total_messages_sent,
       TO_CHAR(last_sent_message_create_time,'HH24:MI:SS') last_sent_change
FROM   gv$xstream_outbound_server
WHERE  server_name = 'XOUT';

PROMPT
PROMPT === 6. XStream queue service placement (what the connector's database.service.name resolves to) ===
SELECT inst_id, name, network_name
FROM   gv$services
WHERE  name LIKE '%XOUT%'
ORDER  BY inst_id;

PROMPT
PROMPT Interpretation:
PROMPT  - Sections 2, 4, 5 and 6 should all point at the SAME instance.
PROMPT  - After a failover, OWNER_INSTANCE changes, and capture, outbound and the service move with it.
PROMPT  - No rows in section 5 means the connector is not attached (yet): check connector status.
