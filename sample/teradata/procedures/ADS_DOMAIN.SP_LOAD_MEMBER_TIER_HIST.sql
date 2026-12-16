REPLACE PROCEDURE ADS_DOMAIN.SP_LOAD_MEMBER_TIER_HIST
(
    IN  P_BATCH_ID     INTEGER,
    OUT P_ROW_COUNT    INTEGER
)
/* ---------------------------------------------------------------------------
   Appends new tier changes to ADS_DOMAIN.MEMBER_TIER_HIST from
   LANDING.MEMBER_TIER_RAW (landed by Informatica session s_m_LND_MEMBER_TIER).
   History is insert-only: a row is added when the member has no row for
   that effective date with the same tier.
   Called by: sample/teradata/bteq/call_sp_load_member_tier_hist.bteq
   --------------------------------------------------------------------------- */
MAIN:
BEGIN
    DECLARE v_job_name VARCHAR(60) DEFAULT 'SP_LOAD_MEMBER_TIER_HIST';

    DECLARE EXIT HANDLER FOR SQLEXCEPTION
    BEGIN
        DECLARE v_err_state CHAR(5);
        SET v_err_state = SQLSTATE;
        SET P_ROW_COUNT = -1;
        INSERT INTO ETL_CTRL.JOB_RUN_LOG
            (JOB_NAME, BATCH_ID, RUN_DATE, STEP_NAME, STATUS, ROW_COUNT, MESSAGE, LOGGED_TS)
        VALUES
            (:v_job_name, :P_BATCH_ID, CURRENT_DATE, 'INSERT', 'FAILED', 0,
             'SQLSTATE ' || :v_err_state, CURRENT_TIMESTAMP(0));
    END;

    INSERT INTO ADS_DOMAIN.MEMBER_TIER_HIST (MEMBER_ID, TIER_CODE, EFFECTIVE_DT, LOAD_TS)
    SELECT  r.MEMBER_ID,
            r.TIER_CODE,
            r.EFFECTIVE_DT,
            r.LOAD_TS
    FROM    LANDING.MEMBER_TIER_RAW r
    WHERE   r.BATCH_ID = :P_BATCH_ID
    AND     r.EFFECTIVE_DT IS NOT NULL
    AND     NOT EXISTS
            (
                SELECT 1
                FROM   ADS_DOMAIN.MEMBER_TIER_HIST h
                WHERE  h.MEMBER_ID    = r.MEMBER_ID      /* NOT CASESPECIFIC on both sides */
                AND    h.EFFECTIVE_DT = r.EFFECTIVE_DT
                AND    h.TIER_CODE    = r.TIER_CODE
            )
    QUALIFY ROW_NUMBER() OVER (PARTITION BY r.MEMBER_ID, r.EFFECTIVE_DT
                               ORDER BY r.SOURCE_UPDATED_TS DESC) = 1;

    SET P_ROW_COUNT = ACTIVITY_COUNT;

    INSERT INTO ETL_CTRL.JOB_RUN_LOG
        (JOB_NAME, BATCH_ID, RUN_DATE, STEP_NAME, STATUS, ROW_COUNT, MESSAGE, LOGGED_TS)
    VALUES
        (:v_job_name, :P_BATCH_ID, CURRENT_DATE, 'INSERT', 'SUCCESS', :P_ROW_COUNT,
         'Tier history appended', CURRENT_TIMESTAMP(0));
END MAIN;
