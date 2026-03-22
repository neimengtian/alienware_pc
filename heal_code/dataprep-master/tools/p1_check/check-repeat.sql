-- p1重复情况统计
USE persistence_raw;
SET @start_time = '2019-01-01 00:00:00';
SET @end_time = '2019-02-01 00:00:00';

-- 1. 业务表的总量
SELECT count(*) FROM GLB_BASE_INFO t WHERE t.DATA_DTIME >= @start_time AND t.DATA_DTIME < @end_time;
SELECT count(*) FROM GLB_IN_HOS_INFO t WHERE t.DATA_DTIME >= @start_time AND t.DATA_DTIME < @end_time;
SELECT count(*) FROM GLB_OUT_HOS_INFO t WHERE t.DATA_DTIME >= @start_time AND t.DATA_DTIME < @end_time;

SELECT count(*) FROM GLB_OP_INFO t WHERE t.DATA_DTIME >= @start_time AND t.DATA_DTIME < @end_time;
SELECT count(*) FROM GLB_OP_APPLY_INFO t WHERE t.DATA_DTIME >= @start_time AND t.DATA_DTIME < @end_time;

SELECT count(*) FROM TRF_BLD_APP_REC t WHERE t.DATA_DTIME >= @start_time AND t.DATA_DTIME < @end_time;
SELECT count(*) FROM TRF_BLD_APP_CAP t WHERE t.DATA_DTIME >= @start_time AND t.DATA_DTIME < @end_time;
SELECT count(*) FROM TRF_BLD_SEND_REC t WHERE t.DATA_DTIME >= @start_time AND t.DATA_DTIME < @end_time;
SELECT count(*) FROM TRF_BLD_TRANS_REC t WHERE t.DATA_DTIME >= @start_time AND t.DATA_DTIME < @end_time;

SELECT count(*) FROM GLB_LAB_RESULT t WHERE t.DATA_DTIME >= @start_time AND t.DATA_DTIME < @end_time;
SELECT count(*) FROM GLB_LAB_DETAIL_RESULT t WHERE t.DATA_DTIME >= @start_time AND t.DATA_DTIME < @end_time;

SELECT count(*) FROM GLB_VITAL_SIGNS t WHERE t.DATA_DTIME >= @start_time AND t.DATA_DTIME < @end_time;


-- 2. 业务表基于业务主键去重复后的数据
SELECT count(distinct(CONCAT(PATIENT_ID,INHOS_TIMES))) FROM GLB_BASE_INFO t WHERE t.DATA_DTIME >= @start_time AND t.DATA_DTIME < @end_time;
SELECT count(distinct(CONCAT(PATIENT_ID,INHOS_TIMES))) FROM GLB_IN_HOS_INFO t WHERE t.DATA_DTIME >= @start_time AND t.DATA_DTIME < @end_time;
SELECT count(distinct(CONCAT(PATIENT_ID,INHOS_TIMES))) FROM GLB_OUT_HOS_INFO t WHERE t.DATA_DTIME >= @start_time AND t.DATA_DTIME < @end_time;

SELECT count(distinct(CONCAT(PATIENT_ID,INHOS_TIMES,OP_RECORD_NO))) FROM GLB_OP_INFO t WHERE t.DATA_DTIME >= @start_time AND t.DATA_DTIME < @end_time;
SELECT count(distinct(CONCAT(PATIENT_ID,INHOS_TIMES,OP_APPLY_NO))) FROM GLB_OP_APPLY_INFO t WHERE t.DATA_DTIME >= @start_time AND t.DATA_DTIME < @end_time;

SELECT count(distinct(CONCAT(APPLY_NO))) FROM TRF_BLD_APP_REC t WHERE t.DATA_DTIME >= @start_time AND t.DATA_DTIME < @end_time;
SELECT count(distinct(CONCAT(APPLY_NO,APPLY_SUB_NO))) FROM TRF_BLD_APP_CAP t WHERE t.DATA_DTIME >= @start_time AND t.DATA_DTIME < @end_time;
SELECT count(distinct(CONCAT(BLD_NO))) FROM TRF_BLD_SEND_REC t WHERE t.DATA_DTIME >= @start_time AND t.DATA_DTIME < @end_time;
SELECT count(distinct(CONCAT(BLD_NO))) FROM TRF_BLD_TRANS_REC t WHERE t.DATA_DTIME >= @start_time AND t.DATA_DTIME < @end_time;

SELECT count(distinct(CONCAT(REPORT_NO))) FROM GLB_LAB_RESULT t WHERE t.DATA_DTIME >= @start_time AND t.DATA_DTIME < @end_time;
SELECT count(distinct(CONCAT(REPORT_NO,ITEM_CODE))) FROM GLB_LAB_DETAIL_RESULT t WHERE t.DATA_DTIME >= @start_time AND t.DATA_DTIME < @end_time;

SELECT count(distinct(CONCAT(PATIENT_ID,INHOS_TIMES,MEASURING_TIME,VITAL_TYPE))) FROM GLB_VITAL_SIGNS t WHERE t.DATA_DTIME >= @start_time AND t.DATA_DTIME < @end_time;

