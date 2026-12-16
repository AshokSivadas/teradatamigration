REPLACE PROCEDURE ADS_DOMAIN.SP_LOAD_MEMBER
(
    IN  P_BATCH_ID     INTEGER,
    IN  P_RUN_DATE     DATE,
    OUT P_ROW_COUNT    INTEGER
)
/* ---------------------------------------------------------------------------
   Keeps ADS_DOMAIN.MEMBER as a type-2 history of the loyalty member master.
   Upstream : Informatica wf_LND_LOYALTY_DAILY (session s_m_LND_MEMBER) -> LANDING.MEMBER_RAW
   Steps    : 1 latest landed row per member (volatile table)
              2 close the current row when name, email, country or status changed
              3 insert a new current row for new and changed members
   --------------------------------------------------------------------------- */
MAIN:
BEGIN
    DECLARE v_job_name   VARCHAR(60) DEFAULT 'SP_LOAD_MEMBER';
    DECLARE v_closed     INTEGER     DEFAULT 0;
    DECLARE v_inserted   INTEGER     DEFAULT 0;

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

    /* 1 */
    CREATE VOLATILE MULTISET TABLE VT_MEMBER AS
    (
        SELECT  r.MEMBER_ID,
                TRIM(r.FIRST_NAME) || ' ' || TRIM(r.LAST_NAME)       AS FULL_NAME,
                LOWER(TRIM(r.EMAIL))                                 AS EMAIL,
                r.COUNTRY_CODE,
                r.JOIN_DATE,
                CASE WHEN r.MEMBER_STATUS = 'A' THEN 'Y' ELSE 'N' END AS IS_ACTIVE
        FROM    LANDING.MEMBER_RAW r
        WHERE   r.BATCH_ID = :P_BATCH_ID
        QUALIFY ROW_NUMBER() OVER (PARTITION BY r.MEMBER_ID ORDER BY r.LOAD_TS DESC) = 1
    ) WITH DATA
    PRIMARY INDEX (MEMBER_ID)
    ON COMMIT PRESERVE ROWS;

    /* 2 */
    UPDATE m
    FROM ADS_DOMAIN.MEMBER m, VT_MEMBER v
    SET VALID_TO   = :P_RUN_DATE - 1,
        IS_CURRENT = 'N'
    WHERE m.MEMBER_ID  = v.MEMBER_ID
      AND m.IS_CURRENT = 'Y'
      AND (   m.FULL_NAME    <> v.FULL_NAME
           OR m.EMAIL        <> v.EMAIL
           OR m.COUNTRY_CODE <> v.COUNTRY_CODE
           OR m.IS_ACTIVE    <> v.IS_ACTIVE);

    SET v_closed = ACTIVITY_COUNT;

    /* 3 */
    INSERT INTO ADS_DOMAIN.MEMBER
        (MEMBER_ID, FULL_NAME, EMAIL, COUNTRY_CODE, JOIN_DATE, IS_ACTIVE, VALID_FROM, VALID_TO, IS_CURRENT)
    SELECT  v.MEMBER_ID,
            v.FULL_NAME,
            v.EMAIL,
            v.COUNTRY_CODE,
            v.JOIN_DATE,
            v.IS_ACTIVE,
            :P_RUN_DATE,
            DATE '9999-12-31',
            'Y'
    FROM    VT_MEMBER v
    WHERE   NOT EXISTS
            (
                SELECT 1
                FROM   ADS_DOMAIN.MEMBER m
                WHERE  m.MEMBER_ID = v.MEMBER_ID
                AND    m.IS_CURRENT = 'Y'
            );

    SET v_inserted = ACTIVITY_COUNT;
    SET P_ROW_COUNT = v_inserted;

    DROP TABLE VT_MEMBER;

    INSERT INTO ETL_CTRL.JOB_RUN_LOG
        (JOB_NAME, BATCH_ID, RUN_DATE, STEP_NAME, STATUS, ROW_COUNT, MESSAGE, LOGGED_TS)
    VALUES
        (:v_job_name, :P_BATCH_ID, :P_RUN_DATE, 'END', 'SUCCESS', :v_inserted,
         'Closed ' || TRIM(CAST(:v_closed AS VARCHAR(10))) || ' rows', CURRENT_TIMESTAMP(0));
END MAIN;
