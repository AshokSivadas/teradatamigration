REPLACE PROCEDURE DM_LOYALTY.SP_LOAD_POINTS_LEDGER
(
    IN  P_BATCH_ID     INTEGER,
    IN  P_RUN_DATE     DATE,
    OUT P_ROW_COUNT    INTEGER
)
/* ---------------------------------------------------------------------------
   Loads partner and redemption points into DM_LOYALTY.POINTS_LEDGER, then
   rebuilds DM_LOYALTY.POINTS_BALANCE for every member with activity.
   Upstream : LANDING.POINTS_TXN_RAW (Informatica s_m_LND_POINTS_TXN), ADS_DOMAIN.MEMBER
   Note     : flight accruals are written to the same ledger by DM_LOYALTY.SP_ACCRUE_FLIGHT_POINTS.
   --------------------------------------------------------------------------- */
MAIN:
BEGIN
    DECLARE v_job_name VARCHAR(60) DEFAULT 'SP_LOAD_POINTS_LEDGER';
    DECLARE v_ledger   INTEGER     DEFAULT 0;

    DECLARE EXIT HANDLER FOR SQLEXCEPTION
    BEGIN
        DECLARE v_err_state CHAR(5);
        SET v_err_state = SQLSTATE;
        SET P_ROW_COUNT = -1;
        INSERT INTO ETL_CTRL.JOB_RUN_LOG
            (JOB_NAME, BATCH_ID, RUN_DATE, STEP_NAME, STATUS, ROW_COUNT, MESSAGE, LOGGED_TS)
        VALUES
            (:v_job_name, :P_BATCH_ID, :P_RUN_DATE, 'END', 'FAILED', 0,
             'SQLSTATE ' || :v_err_state, CURRENT_TIMESTAMP(0));
    END;

    /* Ledger: partner earn (EARN) and redemptions (BURN, stored as negative points).
       Only transactions of current, known members. */
    INSERT INTO DM_LOYALTY.POINTS_LEDGER
        (LEDGER_ID, MEMBER_ID, TXN_DATE, TXN_TYPE, POINTS, SOURCE_SYSTEM, SOURCE_REF, LOAD_TS)
    SELECT  'PTX-' || t.TXN_ID,
            t.MEMBER_ID,
            CAST(t.TXN_TS AS DATE),
            UPPER(t.TXN_TYPE),
            CASE WHEN UPPER(t.TXN_TYPE) = 'BURN' THEN -ABS(t.POINTS) ELSE ABS(t.POINTS) END,
            COALESCE(t.PARTNER_CODE, 'LOYALTY'),
            t.TXN_ID,
            CURRENT_TIMESTAMP(0)
    FROM    LANDING.POINTS_TXN_RAW t
    INNER JOIN ADS_DOMAIN.MEMBER m
            ON m.MEMBER_ID = t.MEMBER_ID
           AND m.IS_CURRENT = 'Y'
    WHERE   t.BATCH_ID = :P_BATCH_ID
    AND     t.POINTS IS NOT NULL
    AND     NOT EXISTS
            (
                SELECT 1 FROM DM_LOYALTY.POINTS_LEDGER l
                WHERE  l.LEDGER_ID = 'PTX-' || t.TXN_ID
            );

    SET v_ledger = ACTIVITY_COUNT;

    /* Balance for members with any ledger activity since the start of the run window. */
    MERGE INTO DM_LOYALTY.POINTS_BALANCE b
    USING
    (
        SELECT  l.MEMBER_ID,
                SUM(l.POINTS)                                                          AS POINTS_BALANCE,
                SUM(CASE WHEN l.TXN_DATE > :P_RUN_DATE - 365 AND l.POINTS > 0
                         THEN l.POINTS ELSE 0 END)                                     AS POINTS_EARNED_12M,
                MAX(l.TXN_DATE)                                                        AS LAST_TXN_DATE
        FROM    DM_LOYALTY.POINTS_LEDGER l
        GROUP BY l.MEMBER_ID
    ) s
       ON b.MEMBER_ID = s.MEMBER_ID
    WHEN MATCHED THEN UPDATE SET
         POINTS_BALANCE    = s.POINTS_BALANCE,
         POINTS_EARNED_12M = s.POINTS_EARNED_12M,
         LAST_TXN_DATE     = s.LAST_TXN_DATE,
         UPDATED_TS        = CURRENT_TIMESTAMP(0)
    WHEN NOT MATCHED THEN INSERT
         (MEMBER_ID, POINTS_BALANCE, POINTS_EARNED_12M, LAST_TXN_DATE, UPDATED_TS)
    VALUES
         (s.MEMBER_ID, s.POINTS_BALANCE, s.POINTS_EARNED_12M, s.LAST_TXN_DATE, CURRENT_TIMESTAMP(0));

    SET P_ROW_COUNT = v_ledger;

    INSERT INTO ETL_CTRL.JOB_RUN_LOG
        (JOB_NAME, BATCH_ID, RUN_DATE, STEP_NAME, STATUS, ROW_COUNT, MESSAGE, LOGGED_TS)
    VALUES
        (:v_job_name, :P_BATCH_ID, :P_RUN_DATE, 'END', 'SUCCESS', :v_ledger,
         'Ledger and balance loaded', CURRENT_TIMESTAMP(0));
END MAIN;
