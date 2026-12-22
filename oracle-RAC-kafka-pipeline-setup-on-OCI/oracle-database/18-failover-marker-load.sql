-- =============================================================================
-- RAC failover lab - Sequenced marker load into MTX_TRANSACTION_ITEMS
-- Run as ordermgmt in the PDB (normally via run-failover-marker-load.sh):
--   sqlplus ordermgmt/<pwd>@XSTRPDB @18-failover-marker-load.sql <run_id> <rows> <sleep_ms>
--
-- Inserts rows whose primary key is FO-<run_id>-<00000001..N>, one commit per row,
-- so every row is an independent CDC event that can be checked in Kafka for gaps
-- (data loss) or duplicates (redelivery).
--
-- Resumable: on start it continues from the highest sequence already committed for
-- <run_id>. If the session dies with its instance mid-run, just run it again.
-- USER_NAME records which RAC instance inserted each row.
-- =============================================================================

WHENEVER SQLERROR EXIT FAILURE
WHENEVER OSERROR EXIT FAILURE
SET SERVEROUTPUT ON
SET VERIFY OFF
SET FEEDBACK OFF

DEFINE run_id   = '&1'
DEFINE rows     = '&2'
DEFINE sleep_ms = '&3'

DECLARE
  c_prefix   CONSTANT VARCHAR2(30) := 'FO-' || '&run_id' || '-';
  c_rows     CONSTANT PLS_INTEGER  := TO_NUMBER('&rows');
  c_sleep_s  CONSTANT NUMBER       := TO_NUMBER('&sleep_ms') / 1000;
  v_inst     VARCHAR2(16)          := SYS_CONTEXT('USERENV', 'INSTANCE_NAME');
  v_start    PLS_INTEGER;
BEGIN
  IF LENGTH('&run_id') > 20 OR NOT REGEXP_LIKE('&run_id', '^[A-Za-z0-9_]+$') THEN
    RAISE_APPLICATION_ERROR(-20001, 'run_id must be 1-20 characters: letters, digits or underscore');
  END IF;

  SELECT NVL(MAX(TO_NUMBER(SUBSTR(unique_seq_number, LENGTH(c_prefix) + 1))), 0) + 1
  INTO   v_start
  FROM   ordermgmt.mtx_transaction_items
  WHERE  SUBSTR(unique_seq_number, 1, LENGTH(c_prefix)) = c_prefix;  -- not LIKE: '_' is a wildcard

  DBMS_OUTPUT.PUT_LINE('Run ' || '&run_id' || ': inserting ' || v_start || '..' || c_rows
                       || ' on instance ' || v_inst);

  FOR i IN v_start .. c_rows LOOP
    INSERT INTO ordermgmt.mtx_transaction_items (
      transfer_id, party_id, user_type, entry_type, account_id,
      transfer_date, transaction_type, second_party, provider_id,
      txn_sequence_number, payment_type_id, second_party_provider_id, unique_seq_number,
      requested_value, approved_value, transfer_status, user_name, transfer_on
    ) VALUES (
      'FO' || i, 'FAILOVER', 'TEST', 'CR', 'ACC-FAILOVER',
      SYSDATE, 'FOTEST', 'FAILOVER', 1,
      i, 1, 1, c_prefix || LPAD(i, 8, '0'),
      i, i, 'COM', 'INST:' || v_inst, SYSTIMESTAMP
    );
    COMMIT;
    IF MOD(i, 100) = 0 THEN
      DBMS_OUTPUT.PUT_LINE('  committed ' || i || ' (' || TO_CHAR(SYSTIMESTAMP, 'HH24:MI:SS') || ')');
    END IF;
    IF c_sleep_s > 0 THEN
      DBMS_SESSION.SLEEP(c_sleep_s);
    END IF;
  END LOOP;

  DBMS_OUTPUT.PUT_LINE('Run ' || '&run_id' || ' complete: ' || c_rows || ' rows committed.');
END;
/

EXIT SUCCESS
