REPLACE PROCEDURE DM_ORDER.SP_LOAD_BOOKING_ITEM
(
    IN  P_BATCH_ID     INTEGER,
    IN  P_RUN_DATE     DATE,
    OUT P_STATUS       VARCHAR(20),
    OUT P_ROW_COUNT    INTEGER
)
/* ---------------------------------------------------------------------------
   Loads DM_ORDER.BOOKING_ITEM from LANDING.BOOKING_ITEM_RAW for one batch.

   Upstream : Informatica wf_LND_BOOKING_DAILY (session s_m_LND_BOOKING_ITEM)
              lands LANDING.BOOKING_ITEM_RAW and LANDING.BOOKING_CANCEL_RAW.
   Called by: sample/teradata/bteq/call_sp_load_booking_item.bteq (Azkaban job sp_load_booking_item)
   Steps    :
     1  log start, check the batch has rows
     2  keep the latest landed row per booking item (volatile table)
     3  write data-quality rejects to ETL_CTRL.DQ_REJECT and drop them
     4  convert fares to the base currency with the latest FX rate on or before the run date
     5  MERGE into DM_ORDER.BOOKING_ITEM (update changed items, insert new ones)
     6  delete cancelled booking items, one row at a time
     7  purge old rejects (dynamic SQL), collect statistics
     8  set status: SUCCESS, or WARNING when rejects exceed the threshold
   Restart  : safe to rerun for the same batch (MERGE plus delete).
   --------------------------------------------------------------------------- */
MAIN:
BEGIN
    DECLARE v_job_name         VARCHAR(60)   DEFAULT 'SP_LOAD_BOOKING_ITEM';
    DECLARE v_step             VARCHAR(60)   DEFAULT 'INIT';
    DECLARE v_landed_cnt       INTEGER       DEFAULT 0;
    DECLARE v_clean_cnt        INTEGER       DEFAULT 0;
    DECLARE v_reject_cnt       INTEGER       DEFAULT 0;
    DECLARE v_no_fx_cnt        INTEGER       DEFAULT 0;
    DECLARE v_merge_cnt        INTEGER       DEFAULT 0;
    DECLARE v_cancel_cnt       INTEGER       DEFAULT 0;
    DECLARE v_reject_pct       DECIMAL(9,4)  DEFAULT 0;
    DECLARE v_reject_limit_pct DECIMAL(9,4)  DEFAULT 5.0000;
    DECLARE v_retention_days   INTEGER       DEFAULT 90;
    DECLARE v_base_currency    CHAR(3)       DEFAULT 'JOD';
    DECLARE v_sql              VARCHAR(2000);
    DECLARE v_msg              VARCHAR(1000);

    /* Any SQL error: log it with the step it happened in, return FAILED. */
    DECLARE EXIT HANDLER FOR SQLEXCEPTION
    BEGIN
        DECLARE v_err_state CHAR(5);
        DECLARE v_err_code  INTEGER;
        SET v_err_state = SQLSTATE;
        SET v_err_code  = SQLCODE;
        SET P_STATUS    = 'FAILED';
        SET P_ROW_COUNT = 0;
        INSERT INTO ETL_CTRL.JOB_RUN_LOG
            (JOB_NAME, BATCH_ID, RUN_DATE, STEP_NAME, STATUS, ROW_COUNT, MESSAGE, LOGGED_TS)
        VALUES
            (:v_job_name, :P_BATCH_ID, :P_RUN_DATE, :v_step, 'FAILED', 0,
             'SQLSTATE ' || :v_err_state || ' SQLCODE ' || TRIM(CAST(:v_err_code AS VARCHAR(10))),
             CURRENT_TIMESTAMP(0));
    END;

    /* ------------------------------------------------------------------ 1 */
    SET v_step = 'START';
    INSERT INTO ETL_CTRL.JOB_RUN_LOG
        (JOB_NAME, BATCH_ID, RUN_DATE, STEP_NAME, STATUS, ROW_COUNT, MESSAGE, LOGGED_TS)
    VALUES
        (:v_job_name, :P_BATCH_ID, :P_RUN_DATE, :v_step, 'RUNNING', NULL, 'Load started', CURRENT_TIMESTAMP(0));

    SELECT COUNT(*) INTO :v_landed_cnt
    FROM   LANDING.BOOKING_ITEM_RAW
    WHERE  BATCH_ID = :P_BATCH_ID;

    IF v_landed_cnt = 0 THEN
        SET P_STATUS    = 'NO_DATA';
        SET P_ROW_COUNT = 0;
        INSERT INTO ETL_CTRL.JOB_RUN_LOG
            (JOB_NAME, BATCH_ID, RUN_DATE, STEP_NAME, STATUS, ROW_COUNT, MESSAGE, LOGGED_TS)
        VALUES
            (:v_job_name, :P_BATCH_ID, :P_RUN_DATE, 'END', 'NO_DATA', 0,
             'No landed rows for this batch', CURRENT_TIMESTAMP(0));
        LEAVE MAIN;
    END IF;

    /* ------------------------------------------------------------------ 2 */
    /* The same booking item can be landed more than once in a batch
       (re-sent by the PSS). Keep the latest landed copy. */
    SET v_step = 'DEDUP';
    CREATE VOLATILE MULTISET TABLE VT_BOOKING_CLEAN AS
    (
        SELECT  r.BOOKING_ITEM_ID,
                r.PNR,
                r.MEMBER_ID,
                r.FLIGHT_DATE,
                r.ORIGIN,
                r.DESTINATION,
                r.CABIN,
                r.FARE_AMOUNT,
                r.CURRENCY_CODE,
                r.BOOKED_TS,
                r.LOAD_TS
        FROM    LANDING.BOOKING_ITEM_RAW r
        WHERE   r.BATCH_ID = :P_BATCH_ID
        QUALIFY ROW_NUMBER() OVER (PARTITION BY r.BOOKING_ITEM_ID
                                   ORDER BY r.LOAD_TS DESC, r.BOOKED_TS DESC) = 1
    ) WITH DATA
    PRIMARY INDEX (BOOKING_ITEM_ID)
    ON COMMIT PRESERVE ROWS;

    /* ------------------------------------------------------------------ 3 */
    SET v_step = 'DQ_REJECT';
    INSERT INTO ETL_CTRL.DQ_REJECT
        (JOB_NAME, BATCH_ID, SOURCE_TABLE, RECORD_KEY, RULE_NAME, REJECTED_TS)
    SELECT :v_job_name, :P_BATCH_ID, 'LANDING.BOOKING_ITEM_RAW', BOOKING_ITEM_ID,
           CASE
               WHEN FLIGHT_DATE IS NULL                       THEN 'FLIGHT_DATE_MISSING'
               WHEN FLIGHT_DATE < :P_RUN_DATE - 730           THEN 'FLIGHT_DATE_TOO_OLD'
               WHEN PNR IS NULL OR TRIM(PNR) = ''             THEN 'PNR_MISSING'
               WHEN ORIGIN = DESTINATION                      THEN 'ORIGIN_EQUALS_DESTINATION'
               WHEN FARE_AMOUNT IS NULL OR FARE_AMOUNT < 0    THEN 'FARE_INVALID'
           END,
           CURRENT_TIMESTAMP(0)
    FROM   VT_BOOKING_CLEAN
    WHERE  FLIGHT_DATE IS NULL
       OR  FLIGHT_DATE < :P_RUN_DATE - 730
       OR  PNR IS NULL OR TRIM(PNR) = ''
       OR  ORIGIN = DESTINATION
       OR  FARE_AMOUNT IS NULL OR FARE_AMOUNT < 0;

    SET v_reject_cnt = ACTIVITY_COUNT;

    DELETE FROM VT_BOOKING_CLEAN
    WHERE  FLIGHT_DATE IS NULL
       OR  FLIGHT_DATE < :P_RUN_DATE - 730
       OR  PNR IS NULL OR TRIM(PNR) = ''
       OR  ORIGIN = DESTINATION
       OR  FARE_AMOUNT IS NULL OR FARE_AMOUNT < 0;

    /* ------------------------------------------------------------------ 4 */
    /* Latest FX rate per currency on or before the run date.
       Note: ORIGIN = DESTINATION above and the currency join below compare
       NOT CASESPECIFIC columns, so 'amm' equals 'AMM' here. */
    SET v_step = 'FX_CONVERT';
    CREATE VOLATILE MULTISET TABLE VT_FX_LATEST AS
    (
        SELECT  CURRENCY_CODE,
                RATE_DATE,
                RATE_TO_BASE
        FROM    REF.FX_RATE
        WHERE   RATE_DATE <= :P_RUN_DATE
        QUALIFY ROW_NUMBER() OVER (PARTITION BY CURRENCY_CODE ORDER BY RATE_DATE DESC) = 1
    ) WITH DATA
    PRIMARY INDEX (CURRENCY_CODE)
    ON COMMIT PRESERVE ROWS;

    /* Items whose currency has no rate cannot be priced: reject them. */
    INSERT INTO ETL_CTRL.DQ_REJECT
        (JOB_NAME, BATCH_ID, SOURCE_TABLE, RECORD_KEY, RULE_NAME, REJECTED_TS)
    SELECT :v_job_name, :P_BATCH_ID, 'LANDING.BOOKING_ITEM_RAW', c.BOOKING_ITEM_ID,
           'FX_RATE_MISSING', CURRENT_TIMESTAMP(0)
    FROM   VT_BOOKING_CLEAN c
    WHERE  c.CURRENCY_CODE <> :v_base_currency
    AND    NOT EXISTS (SELECT 1 FROM VT_FX_LATEST f WHERE f.CURRENCY_CODE = c.CURRENCY_CODE);

    SET v_no_fx_cnt  = ACTIVITY_COUNT;
    SET v_reject_cnt = v_reject_cnt + v_no_fx_cnt;

    CREATE VOLATILE MULTISET TABLE VT_BOOKING_FX AS
    (
        SELECT  c.BOOKING_ITEM_ID,
                UPPER(c.PNR)                                         AS PNR,
                c.MEMBER_ID,
                c.FLIGHT_DATE,
                c.ORIGIN,
                c.DESTINATION,
                c.CABIN,
                CASE
                    WHEN c.CURRENCY_CODE = :v_base_currency THEN c.FARE_AMOUNT
                    ELSE CAST(c.FARE_AMOUNT * f.RATE_TO_BASE AS DECIMAL(12,2))
                END                                                  AS FARE_AMOUNT,
                c.BOOKED_TS
        FROM    VT_BOOKING_CLEAN c
        LEFT JOIN VT_FX_LATEST f
               ON f.CURRENCY_CODE = c.CURRENCY_CODE
        WHERE   c.CURRENCY_CODE = :v_base_currency
           OR   f.CURRENCY_CODE IS NOT NULL
    ) WITH DATA
    PRIMARY INDEX (BOOKING_ITEM_ID)
    ON COMMIT PRESERVE ROWS;

    SELECT COUNT(*) INTO :v_clean_cnt FROM VT_BOOKING_FX;

    /* ------------------------------------------------------------------ 5 */
    SET v_step = 'MERGE';
    MERGE INTO DM_ORDER.BOOKING_ITEM tgt
    USING VT_BOOKING_FX src
       ON tgt.BOOKING_ITEM_ID = src.BOOKING_ITEM_ID
    WHEN MATCHED THEN UPDATE SET
         PNR         = src.PNR,
         MEMBER_ID   = src.MEMBER_ID,
         FLIGHT_DATE = src.FLIGHT_DATE,
         ORIGIN      = src.ORIGIN,
         DESTINATION = src.DESTINATION,
         CABIN       = src.CABIN,
         FARE_AMOUNT = src.FARE_AMOUNT,
         BOOKED_TS   = src.BOOKED_TS
    WHEN NOT MATCHED THEN INSERT
         (BOOKING_ITEM_ID, PNR, MEMBER_ID, FLIGHT_DATE, ORIGIN, DESTINATION, CABIN, FARE_AMOUNT, BOOKED_TS)
    VALUES
         (src.BOOKING_ITEM_ID, src.PNR, src.MEMBER_ID, src.FLIGHT_DATE, src.ORIGIN,
          src.DESTINATION, src.CABIN, src.FARE_AMOUNT, src.BOOKED_TS);

    SET v_merge_cnt = ACTIVITY_COUNT;

    INSERT INTO ETL_CTRL.JOB_RUN_LOG
        (JOB_NAME, BATCH_ID, RUN_DATE, STEP_NAME, STATUS, ROW_COUNT, MESSAGE, LOGGED_TS)
    VALUES
        (:v_job_name, :P_BATCH_ID, :P_RUN_DATE, :v_step, 'DONE', :v_merge_cnt,
         'Landed ' || TRIM(CAST(:v_landed_cnt AS VARCHAR(10))) ||
         ', clean ' || TRIM(CAST(:v_clean_cnt AS VARCHAR(10))) ||
         ', rejected ' || TRIM(CAST(:v_reject_cnt AS VARCHAR(10))),
         CURRENT_TIMESTAMP(0));

    /* ------------------------------------------------------------------ 6 */
    /* Cancellations: delete the booking item. Written row by row in the
       original code; a set-based DELETE ... WHERE EXISTS gives the same result. */
    SET v_step = 'CANCEL';
    FOR cancel_row AS cancel_cur CURSOR FOR
        SELECT  BOOKING_ITEM_ID, CANCEL_REASON
        FROM    LANDING.BOOKING_CANCEL_RAW
        WHERE   BATCH_ID = :P_BATCH_ID
    DO
        DELETE FROM DM_ORDER.BOOKING_ITEM
        WHERE  BOOKING_ITEM_ID = cancel_row.BOOKING_ITEM_ID;

        IF ACTIVITY_COUNT > 0 THEN
            SET v_cancel_cnt = v_cancel_cnt + 1;
        END IF;
    END FOR;

    INSERT INTO ETL_CTRL.JOB_RUN_LOG
        (JOB_NAME, BATCH_ID, RUN_DATE, STEP_NAME, STATUS, ROW_COUNT, MESSAGE, LOGGED_TS)
    VALUES
        (:v_job_name, :P_BATCH_ID, :P_RUN_DATE, :v_step, 'DONE', :v_cancel_cnt,
         'Cancelled booking items deleted', CURRENT_TIMESTAMP(0));

    /* ------------------------------------------------------------------ 7 */
    SET v_step = 'HOUSEKEEPING';
    SET v_sql = 'DELETE FROM ETL_CTRL.DQ_REJECT'
             || ' WHERE JOB_NAME = ''' || v_job_name || ''''
             || ' AND REJECTED_TS < CURRENT_TIMESTAMP(0) - INTERVAL ''' || TRIM(CAST(v_retention_days AS VARCHAR(5))) || ''' DAY';
    CALL DBC.SysExecSQL(:v_sql);

    SET v_sql = 'COLLECT STATISTICS ON DM_ORDER.BOOKING_ITEM'
             || ' COLUMN (BOOKING_ITEM_ID), COLUMN (MEMBER_ID), COLUMN (FLIGHT_DATE)';
    CALL DBC.SysExecSQL(:v_sql);

    DROP TABLE VT_BOOKING_FX;
    DROP TABLE VT_FX_LATEST;
    DROP TABLE VT_BOOKING_CLEAN;

    /* ------------------------------------------------------------------ 8 */
    SET v_step = 'END';
    SET v_reject_pct = CAST(v_reject_cnt AS DECIMAL(18,4)) * 100 / v_landed_cnt;

    IF v_reject_pct > v_reject_limit_pct THEN
        SET P_STATUS = 'WARNING';
        SET v_msg    = 'Reject rate ' || TRIM(CAST(v_reject_pct AS VARCHAR(12))) || '% above limit';
    ELSE
        SET P_STATUS = 'SUCCESS';
        SET v_msg    = 'Load finished';
    END IF;

    SET P_ROW_COUNT = v_merge_cnt;

    INSERT INTO ETL_CTRL.JOB_RUN_LOG
        (JOB_NAME, BATCH_ID, RUN_DATE, STEP_NAME, STATUS, ROW_COUNT, MESSAGE, LOGGED_TS)
    VALUES
        (:v_job_name, :P_BATCH_ID, :P_RUN_DATE, :v_step, :P_STATUS, :P_ROW_COUNT, :v_msg, CURRENT_TIMESTAMP(0));

END MAIN;
