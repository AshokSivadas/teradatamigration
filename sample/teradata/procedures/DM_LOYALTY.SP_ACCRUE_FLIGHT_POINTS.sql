REPLACE PROCEDURE DM_LOYALTY.SP_ACCRUE_FLIGHT_POINTS
(
    IN  P_RUN_DATE     DATE,
    OUT P_ROW_COUNT    INTEGER
)
/* ---------------------------------------------------------------------------
   Accrues points for flown booking items into DM_LOYALTY.POINTS_LEDGER.
   Points = fare in base currency x tier multiplier, for flights on P_RUN_DATE - 1.
   Upstream : DM_ORDER.BOOKING_ITEM, ADS_DOMAIN.MEMBER_TIER_HIST
   Note     : the same ledger is also loaded by DM_LOYALTY.SP_LOAD_POINTS_LEDGER.
   --------------------------------------------------------------------------- */
MAIN:
BEGIN
    DECLARE v_job_name VARCHAR(60) DEFAULT 'SP_ACCRUE_FLIGHT_POINTS';

    INSERT INTO DM_LOYALTY.POINTS_LEDGER
        (LEDGER_ID, MEMBER_ID, TXN_DATE, TXN_TYPE, POINTS, SOURCE_SYSTEM, SOURCE_REF, LOAD_TS)
    SELECT  'FLT-' || b.BOOKING_ITEM_ID,
            b.MEMBER_ID,
            b.FLIGHT_DATE,
            'FLIGHT',
            CAST(b.FARE_AMOUNT * CASE TRIM(t.TIER_CODE)
                                     WHEN 'PLATINUM' THEN 3.0
                                     WHEN 'GOLD'     THEN 2.0
                                     WHEN 'SILVER'   THEN 1.5
                                     ELSE 1.0
                                 END AS INTEGER),
            'PSS',
            b.BOOKING_ITEM_ID,
            CURRENT_TIMESTAMP(0)
    FROM    DM_ORDER.BOOKING_ITEM b
    LEFT JOIN
    (
        SELECT MEMBER_ID, TIER_CODE
        FROM   ADS_DOMAIN.MEMBER_TIER_HIST
        WHERE  EFFECTIVE_DT <= :P_RUN_DATE
        QUALIFY ROW_NUMBER() OVER (PARTITION BY MEMBER_ID ORDER BY EFFECTIVE_DT DESC, LOAD_TS DESC) = 1
    ) t
           ON t.MEMBER_ID = b.MEMBER_ID
    WHERE   b.MEMBER_ID IS NOT NULL
    AND     b.FLIGHT_DATE = :P_RUN_DATE - 1
    AND     NOT EXISTS
            (
                SELECT 1 FROM DM_LOYALTY.POINTS_LEDGER l
                WHERE  l.LEDGER_ID = 'FLT-' || b.BOOKING_ITEM_ID
            );

    SET P_ROW_COUNT = ACTIVITY_COUNT;

    INSERT INTO ETL_CTRL.JOB_RUN_LOG
        (JOB_NAME, BATCH_ID, RUN_DATE, STEP_NAME, STATUS, ROW_COUNT, MESSAGE, LOGGED_TS)
    VALUES
        (:v_job_name, 0, :P_RUN_DATE, 'END', 'SUCCESS', :P_ROW_COUNT,
         'Flight points accrued', CURRENT_TIMESTAMP(0));
END MAIN;
