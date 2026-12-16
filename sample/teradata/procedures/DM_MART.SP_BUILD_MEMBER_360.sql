REPLACE PROCEDURE DM_MART.SP_BUILD_MEMBER_360
(
    IN  P_RUN_DATE     DATE,
    OUT P_ROW_COUNT    INTEGER
)
/* ---------------------------------------------------------------------------
   Rebuilds DM_MART.MEMBER_360: one row per current member with tier, travel
   in the last 12 months and points balance.
   Upstream : ADS_DOMAIN.MEMBER, DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR, DM_LOYALTY.POINTS_BALANCE
   Full refresh.
   --------------------------------------------------------------------------- */
MAIN:
BEGIN
    DECLARE v_job_name VARCHAR(60) DEFAULT 'SP_BUILD_MEMBER_360';

    DELETE FROM DM_MART.MEMBER_360 ALL;

    INSERT INTO DM_MART.MEMBER_360
        (MEMBER_ID, FULL_NAME, COUNTRY_CODE, TENURE_YEARS, CURRENT_TIER, TRIPS_12M,
         REVENUE_12M, POINTS_BALANCE, LAST_FLIGHT_DATE, SNAPSHOT_DATE)
    WITH travel AS
    (
        SELECT  a.MEMBER_ID,
                COUNT(DISTINCT a.PNR)       AS TRIPS_12M,
                SUM(a.FARE_AMOUNT)          AS REVENUE_12M,
                MAX(a.FLIGHT_DATE)          AS LAST_FLIGHT_DATE,
                MAX(a.TIER_CODE)            AS CURRENT_TIER
        FROM    DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR a
        WHERE   a.FLIGHT_DATE > :P_RUN_DATE - 365
        AND     a.MEMBER_ID IS NOT NULL
        GROUP BY a.MEMBER_ID
    )
    SELECT  m.MEMBER_ID,
            m.FULL_NAME,
            m.COUNTRY_CODE,
            (:P_RUN_DATE - m.JOIN_DATE) / 365,
            COALESCE(tr.CURRENT_TIER, 'BLUE'),
            COALESCE(tr.TRIPS_12M, 0),
            COALESCE(tr.REVENUE_12M, 0),
            COALESCE(pb.POINTS_BALANCE, 0),
            tr.LAST_FLIGHT_DATE,
            :P_RUN_DATE
    FROM    ADS_DOMAIN.MEMBER m
    LEFT JOIN travel tr
           ON tr.MEMBER_ID = m.MEMBER_ID
    LEFT JOIN DM_LOYALTY.POINTS_BALANCE pb
           ON pb.MEMBER_ID = m.MEMBER_ID
    WHERE   m.IS_CURRENT = 'Y';

    SET P_ROW_COUNT = ACTIVITY_COUNT;

    INSERT INTO ETL_CTRL.JOB_RUN_LOG
        (JOB_NAME, BATCH_ID, RUN_DATE, STEP_NAME, STATUS, ROW_COUNT, MESSAGE, LOGGED_TS)
    VALUES
        (:v_job_name, 0, :P_RUN_DATE, 'END', 'SUCCESS', :P_ROW_COUNT,
         'Member 360 rebuilt', CURRENT_TIMESTAMP(0));
END MAIN;
