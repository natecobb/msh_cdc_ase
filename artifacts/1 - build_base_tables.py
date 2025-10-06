# Databricks notebook source
# MAGIC %md
# MAGIC # Setup

# COMMAND ----------

# MAGIC %load_ext autoreload
# MAGIC %autoreload 2

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.functions import col, lit, when, regexp_extract, min, max, count, sum, first, last, row_number

from pyspark.sql.connect.dataframe import DataFrame
from pyspark.sql.types import LongType
from pyspark.sql.window import Window
import pyspark.sql.types as T

import re

# COMMAND ----------

import logging
logging.basicConfig(level=logging.INFO)

# COMMAND ----------

from utils.build import build_widgets, materialize, materialize_cohort, materialize_raw, materialize_transformed, clean_names, _stub_skip_transform
build_widgets(dbutils)
parameters = dbutils.widgets.getAll()

source_params={key:value for key, value in parameters.items() if key in ["source_catalog", "source_schema"]} 
target_params={key:value for key, value in parameters.items() if key in ["target_catalog", "target_schema", "target_table_prefix"]} 


# COMMAND ----------

# MAGIC %md
# MAGIC # Cohort

# COMMAND ----------

spark.sql("""
WITH
  PopulationICU AS (
    SELECT * 
    FROM  IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || 'sam_critical_care_population_icu')
    WHERE CORESStartDT IS NOT NULL
  ),
    Encounters AS (
    SELECT EncounterID, EDWPatientID, PatientID, EncounterEndDTS, EncounterStartDTS
    FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || 'shared_clinical_encounter')
  ),
  BasicCohort AS (
    SELECT 
      e.EncounterID,
      try_cast(e.EDWPatientID AS INT) EDWPatientID,
      e.EDWPatientID EDWPatientStringID,
      e.PatientID AS PersonID,
      e.EncounterStartDTS AS RegistrationDTS,
      e.EncounterEndDTS AS DischargeDTS,
      p.ICUStayStartDTS AS StayStartDTS, 
      p.ICUStayEndDTS AS StayEndDTS,
      p.FacilityID AS Facility,
      p.ICUUnitDSC AS Area,
      Person.DeceasedDTS,
      Person.DeceasedCVCD,
      Person.DeceasedCVDSC,
      -- pm.MortalitySourceDSC,
      -- pm.MortalityDTS
      CASE WHEN DeceasedDTS <= StayEndDTS THEN True ELSE False END AS is_icu_mortality,
      CASE WHEN DeceasedDTS <= DischargeDTS THEN True ELSE False END AS is_admission_mortality
    
    FROM PopulationICU p
    INNER JOIN Encounters e 
      ON p.EncounterID = e.EncounterID
    INNER JOIN IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || 'cerner_person_person') Person
      ON Person.PersonID = e.PatientID
    -- LEFT JOIN PatientMortality pm ON e.EDWPatientID = pm.EDWPatientID
  ),
  BasicCohortCleaned AS (
    SELECT * FROM BasicCohort
        WHERE 
          -- Have to be on the CORES no more than 12 hours before registration
          StayStartDTS > RegistrationDTS - INTERVAL 12 HOURS
          -- And the stay has to be at least an hour, eg no one that dies in the ED despite getting put on a critical care list
          AND StayStartDTS < DischargeDTS - INTERVAL 1 HOUR
          -- Changed this 2025-03-29 / 
          -- Filter out encounters from wrong hospital - usually pending transfers
          -- where patient is added to list of accepting hospital pre-arrival
          AND NOT (
            (Facility = 'MWHC' AND Area IN ('MGUH - MICU', 'MGUH - NeuroICU', 'MGUH - SICU'))
            OR (Facility = 'MGUH' AND Area IN ('MWHC - SICU', 'MWHC - MICU'))
          )
  ), 
  BasicCohortCleanedExtended AS (
    SELECT 
      *,
      -- LOS calculations
      CAST(ROUND(UNIX_TIMESTAMP(StayEndDTS) - UNIX_TIMESTAMP(StayStartDTS)) / 3600 AS INT) AS icu_stay_los_hours,
      DATEDIFF(DATE(StayEndDTS), DATE(StayStartDTS)) + 1 AS icu_stay_los_calendar_days,
      
      -- Sequence numbering using window function
      ROW_NUMBER() OVER (PARTITION BY EncounterID ORDER BY StayStartDTS) AS icu_admission_seq,
      
      -- Lead and lag for bounce back detection
      LEAD(StayStartDTS) OVER (PARTITION BY EncounterID ORDER BY StayStartDTS) AS next_icu_admission_dts,
      LAG(StayEndDTS) OVER (PARTITION BY EncounterID ORDER BY StayStartDTS) AS last_icu_discharge_dts
    FROM 
      BasicCohortCleaned
  )
  SELECT
    *,
    -- Count total admissions per encounter
    MAX(icu_admission_seq) OVER (PARTITION BY EncounterID) AS total_icu_admissions,
    -- Bounce back flags
    CASE WHEN last_icu_discharge_dts IS NOT NULL THEN TRUE ELSE FALSE END AS is_icu_bounce_back,
    CASE WHEN next_icu_admission_dts IS NOT NULL THEN TRUE ELSE FALSE END AS has_icu_bounce_back
  FROM
    BasicCohortCleanedExtended

WHERE 
Facility IN ("MWHC", "MGUH", "MSMHC") 
AND StayStartDTS BETWEEN '2020-01-01' AND '2024-12-31'
AND StayEndDTS IS NOT NULL 
""", parameters).createOrReplaceTempView("icu_base_cohort_v")


# COMMAND ----------

# MAGIC %md
# MAGIC # Patient/Encounter Information, Demographics, Movement

# COMMAND ----------

# MAGIC %md
# MAGIC ## Patients

# COMMAND ----------

spark.sql("""SELECT 
  DISTINCT
  PtXWalkCerner.PatientID AS PersonID,
  PtXWalkCentricity.PatientID AS PatientID,
  try_cast(p.EDWPatientID AS INT) AS EDWPatientID, 
  p.PatientFullNM, 
  p.GenderCD, p.GenderDSC, p.GenderNormDSC,
  p.BirthDTS, p.DeathDTS,
  p.RaceCD, p.RaceDSC, p.RaceNormDSC,
  p.EthnicGroupCD, p.EthnicGroupDSC, p.EthnicGroupNormDSC,
  p.LanguageDSC,
  p.ReligionDSC
 FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || 'shared_person_patient')  p
 LEFT JOIN IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || 'shared_person_patient_cross_walk') PtXWalkCerner -- check if this or alternate spelling
   ON p.EDWPatientID = PtXWalkCerner.EDWPatientID 
   AND PtXWalkCerner.RowSourceDSC = 'Cerner' 
   AND PtXWalkCerner.PatientIDTypeDSC = 'PersonID'
 LEFT JOIN IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || 'shared_person_patient_cross_walk') PtXWalkCentricity
   ON p.EDWPatientID = PtXWalkCentricity.EDWPatientID 
   AND PtXWalkCentricity.RowSourceDSC = 'Centricity' 
   AND PtXWalkCentricity.PatientIDTypeDSC = 'PatientID'
  WHERE PtXWalkCerner.PatientID IS NOT NULL
  ;
""", parameters).createOrReplaceTempView("icu_patients_v")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Encounters

# COMMAND ----------

spark.sql("""
SELECT PersonID,
       EncounterID,
       EncounterClassCVDSC, EncounterStatusCVDSC,
       RegistrationDTS, EstimatedArriveDTS, ArriveDTS,
       DepartDTS, DischargeDTS, DischargeDispositionCVDSC, DischargeToLocationCVDSC,
       AdmitTypeCVDSC, AdmitSourceCVDSC,
       IsolationCVDSC,
       MedicalServiceCVDSC,
       FacilityLocationCVCD, FacilityLocationCVDSC,
       NurseUnitLocationCVDisplayDSC, RoomLocationCVDSC, BedLocationCVDSC,
       ReasonForVisitDSC,
       FinancialClassCVDSC,
       ReferringFacilityCVCD, ReferringFacilityCVDSC
  FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || 'cerner_encounter_encounter') Encounter
;
""", parameters).createOrReplaceTempView("icu_encounters_v")


# COMMAND ----------

# MAGIC %md
# MAGIC ## Location History

# COMMAND ----------

spark.sql("""
  SELECT DISTINCT 
    Encounter.PersonID,
    LH.EncounterID,
    LH.ArriveDTS AS EncounterArriveDTS,
    EncounterLocationHistoryID,
    LH.LocationCVCD, LH.LocationCVDSC, LH.LocationCVDisplayDSC, 
    LH.UpdateCNT, 
    LH.ActiveIndicatorCD, LH.ActiveStatusCVCD, 
    LH.ActiveStatusCVDSC, LH.ActiveStatusCVDisplayDSC, 
    LH.BeginEffectiveDTS,  LH.EndEffectiveDTS, 
    LH.ArriveDTS, LH.DepartDTS, 
    LH.FacilityLocationCVCD, LH.FacilityLocationCVDSC, LH.FacilityLocationCVDisplayDSC, 
    LH.NurseUnitLocationCVCD, LH.NurseUnitLocationCVDSC, LH.NurseUnitLocationCVDisplayDSC, 
    LH.RoomLocationCVCD, LH.RoomLocationCVDSC, LH.RoomLocationCVDisplayDSC, 
    LH.BedLocationCVCD, LH.BedLocationCVDSC, LH.BedLocationCVDisplayDSC, 
    LH.MedicalServiceCVCD, LH.MedicalServiceCVDSC, LH.MedicalServiceCVDisplayDSC,
    LH.IsolationCVCD, LH.IsolationCVDSC, LH.IsolationCVDisplayDSC
  FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || 'cerner_encounter_location_history') LH
  JOIN IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || 'cerner_encounter_encounter') Encounter
    ON Encounter.EncounterID = LH.EncounterID
  WHERE LH.EncounterTypeCVDisplayDSC != 'Preadmit'
  AND LH.RoomLocationCVDisplayDSC != 'SWAP'
  AND LH.ActiveStatusCVDSC = 'Active'
  """, parameters).createOrReplaceTempView("icu_location_history_v")

# COMMAND ----------

# MAGIC %md
# MAGIC # Evaluations and Status

# COMMAND ----------

# MAGIC %md
# MAGIC ## Code Status

# COMMAND ----------


spark.sql("""
  SELECT 
    PersonID, 
    EncounterID, 
    EventStartDTS, 
    ResultVal as CodeStatus
  FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || 'cerner_clinical_event') 
  WHERE 
    EventCVCD = 4699284 -- 'Code Status'
  ;""", 
  parameters
  ).createOrReplaceTempView("icu_code_status_events_v")

def code_status_transform(df):
    # Explode the comma-separated values
    df = df.distinct().withColumn(
        "CodeStatus",
        F.explode(F.split(F.col("CodeStatus"), ","))
    )

    # Create pivot table with TRUE values
    pivoted = df.groupBy("PersonID", "EncounterID", "EventStartDTS").pivot("CodeStatus").agg(F.lit(True))

    # Handle columns that might not exist in every group
    # Clean column names
    return clean_names(pivoted)

# COMMAND ----------

# MAGIC %md
# MAGIC # Observations

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vital Signs

# COMMAND ----------

# MAGIC %md
# MAGIC ### Glasow Coma Scale

# COMMAND ----------

spark.sql("""
    SELECT 
        EncounterID, 
        PersonID, 
        EventID,
        ResultVal,
        TRY_CAST(ResultVal AS INT) AS GCS,
        EventEndDTS, ValidFromDTS, ValidUntilDTS
    FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || 'cerner_clinical_event')
    WHERE
        EventCVCD = 55058259 --Glasgow Coma
        AND AuthenticFlagCD = 1
        AND ValidUntilDTS > '2100-01-01 00:00:00'
        AND EventClassCVCD = 233
;""", 
parameters
).createOrReplaceTempView("icu_gcs_events_v")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Height/Weight

# COMMAND ----------

spark.sql("""
    SELECT 
        PersonID, 
        EncounterID, 
        CAST(ValidFromDTS AS DATE) ValidFromDT,
        ValidFromDTS,
        EventCVCD, EventCVDSC,
        ResultVal, 
        TRY_CAST(ResultVal AS FLOAT) ResultValNUM,
        ResultUnitCVDSC, 
        ResultStatusCVDSC,
        CASE 
            WHEN EventCVCD IN (4154129, 58414809) THEN 'Height'
            WHEN EventCVCD IN (4154123, 4154120, 58414826) THEN 'Weight'
            ELSE 'Error' 
        END AS EventCVDSC_COLLAPSED
    FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || 'cerner_clinical_event') Event
    where EventCVCD IN (
      4154129, --Height/Length Dosing
      58414809, --Height, Length Nutrition
  	  -- 4154123, --Weight Dosing
      4154120, -- Weight Measured (Non-Dosing)
      58414826 -- Weight Nutrition
    ) 
    AND RTRIM(ResultVAL) <> ''
    AND ResultUnitCVDSC IN ('Centimeter', 'Kilogram')
;""", parameters).createOrReplaceTempView("icu_height_weight_v")


def height_weight_transform(df):
    window_spec = Window.partitionBy("EncounterID", "EventCVDSC_COLLAPSED").orderBy("ValidFromDTS")

    result_df = df.withColumn("row_num", F.row_number().over(window_spec)) \
        .filter(col("row_num") == 1) \
        .select("PersonID", "EncounterID", "ValidFromDT", "EventCVDSC_COLLAPSED", "EventCVDSC",
                "ResultUnitCVDSC", "ResultValNUM") \
        .groupBy("PersonID", "EncounterID", "ValidFromDT") \
        .pivot("EventCVDSC_COLLAPSED") \
        .agg(F.first("ResultValNUM"))

    result_df = clean_names(result_df)

    return result_df


# COMMAND ----------

# MAGIC %md
# MAGIC ### Temp/BP/HR/RR

# COMMAND ----------

spark.sql("""
  SELECT DISTINCT PersonID, EncounterID, 
       coalesce(EventEndDTS, EventStartDTS, ValidFromDTS) EventStartDTS,
       CASE
           WHEN EventCVDSC LIKE '%Temp%' THEN 'Temperature'
           WHEN EventCVDSC LIKE '%Systolic%' THEN 'Systolic Blood Pressure'
           WHEN EventCVDSC LIKE '%Diastolic%' THEN 'Diastolic Blood Pressure'
           WHEN EventCVDSC LIKE 'MAP%' THEN 'Mean Arterial Pressure'
           WHEN EventCVDSC LIKE '%Respiratory%' THEN 'Respiratory Rate'
           WHEN EventCVDSC LIKE '%Rate%' THEN 'Heart Rate'
           ELSE EventCVDSC
           END AS VitalSignDSC,
        CASE
           WHEN EventCVDSC LIKE '%Rectal%' THEN 'Rectal'
           WHEN EventCVDSC LIKE '%Oral%' THEN 'Oral'
           WHEN EventCVDSC LIKE '%Axillary%' THEN 'Axillary'
           WHEN EventCVDSC LIKE '%Temporal%' THEN 'Temporal'
           WHEN EventCVDSC LIKE '%A-Line%' THEN 'A-Line'
           WHEN EventCVDSC LIKE '%Automated%' THEN 'Automated Cuff'
           WHEN EventCVDSC LIKE '%Manual%' THEN 'Manual Cuff'
           WHEN EventCVDSC LIKE '%Monitor%' THEN 'Monitor'
           ELSE 'Other'
           END AS VitalSignSourceDSC,     
       EventCVDSC, 
       ResultUnitCVDisplayDSC, 
       ResultVAL AS ResultStringVAL,
       TRY_CAST(ResultVAL AS DECIMAL(4,1)) AS ResultVal
FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || 'cerner_clinical_event') Event
WHERE 
  ResultStatusCVDSC = 'Auth (Verified)'
  AND AuthenticFlagCD = 1
  AND ValidUntilDTS > '2100-01-01 00:00:00'
  AND EventClassCVCD = 233 -- Numeric
  AND (
          EventCVCD IN (
              823748115, --'Monitored Body Temp 1',
              703530, -- 'Temperature Rectal',
              703558, -- 'Temperature Oral',
              703535, -- 'Temperature Axillary',
              4934169 -- 'Temperature Temporal'
            )
            OR EventCVCD IN (
              2700541, -- Heart Rate Monitored
              703550, -- Apical Heart Rate
              703511 -- Peripheral Pulse Rate
            )
            OR EventCVCD IN (
               102225120,   -- 'Systolic BP, Automated'
               703501,      -- Systolic BP, Manual
               2808512,     -- 'Systolic Blood Pressure A-Line',
               1149558107,  -- 'Systolic Blood Pressure A-Line 2',
               102224950,   -- 'Diastolic BP, Automated'
               703516,       -- Diastolic BP, Manual
               2808516,     -- 'Diastolic Blood Pressure A-Line'
               1149558145,  -- 'Diastolic Blood Pressure A-Line 2'
               703306,      -- 'MAP, Automated'
               102224111,   -- 'MAP, Manual'
               4170471,     -- 'MAP, A-line 1'
               1149558205   -- 'MAP, A-line 2'
              )
            OR EventCVCD IN (
               2700547      --'Central Venous Pressure'
               )
            OR EventCVCD IN (
                3623994     -- 'SpO2'
                )
            OR EventCVCD IN (
                3623797,    -- 'Respiratory Rate Total',
                703540,     -- 'Respiratory Rate',
                7919668     -- 'Respiratory Rate, Spontaneous'
                )
    )
;""", parameters).createOrReplaceTempView("icu_vital_signs_v")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Lab Tests

# COMMAND ----------

spark.sql("""
  SELECT 
    PatientID AS PersonID, EncounterID,
    ComponentCD, 
    ComponentDSC,
    CollectedDTS, ResultDTS,
    ValueTXT AS ResultResultValueText,
    ValueNBR, 
    UnitDSC, 
    StatusDSC,
    LabResultID::BIGINT, 
    LabResultSourceDSC,
    OrderID::BIGINT, 
    OrderSourceDSC
  FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || 'shared_clinical_lab_result')
  WHERE ValueTXT NOT ILIKE ANY 
    ('duplica%'
    ,'cancel%'
    ,'dulpica%'
    ,'DR.CANCEL%'
    ,'SENT TO %')
;""", parameters).createOrReplaceTempView("icu_lab_tests_v")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Oxygen/Vent/ABGs

# COMMAND ----------

# MAGIC %md
# MAGIC ### Vent Settings

# COMMAND ----------

spark.sql("""
  SELECT 
    VentResultEvents.PersonID, VentResultEvents.EncounterID, 
    VentResultEvents.EventStartDTS,
    EventCVCD, RTRIM(EventCVDSC) EventCVDSC, ResultVal, ResultUnitCVDSC,
    SourceCVDSC, ResultStatusCVDSC
  FROM (
    SELECT PersonID, EncounterID, EventStartDTS
    FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || 'cerner_clinical_event')  Event
    WHERE 
    EventCVCD = 2796635 -- Ventilator Mode
    AND RTRIM(ResultVAL) <> ''
  ) AS VentResultEvents
  JOIN IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || 'cerner_clinical_event')  Event ON
      Event.EncounterID = VentResultEvents.EncounterID AND Event.EventStartDTS = VentResultEvents.EventStartDTS
  WHERE 
  RTRIM(ResultVAL) <> ''
  AND EventCVCD IN (
      3623806, -- Ventilator Model
      2796635, -- Ventilator Mode
      102265384, -- Respiratory Rate, Set
      102224973, --  Tidal Volume Set
      2796666, --Set Positive End Expiratory Pressure
      2700657, -- FIO2
      2796663, -- Inspiratory Time
      3623991, -- Rise Time Seconds
      1715288565, -- Minute Volume, Set
      4797262,  -- Pressure High
      4797272,  -- Pressure Low
      4824388,  -- Time High
      4824398,  -- Time Low
      2332508, -- Peak Inspiratory Pressure
      2796783, -- Tidal Volume, Exhaled
      1715325813, -- Tidal Volume, Inspiratory
      2796654, -- Minute Volume
      2902517, -- Mean Airway Pressure
      102263207, -- ETCO2 (monitor)
      2796758, -- Compliance, Dynamic
      2796780, -- Auto-PEEP
      2796771 -- Plateau Pressure
  )
;""", parameters).createOrReplaceTempView("icu_vent_events_v")

def transform_vent_events(df):
    num_set_col_names = ["set_positive_end_expiratory_pressure", "fio2",
                         "tidal_volume_set", "respiratory_rate_set",
                         "rise_time_seconds", "inspiratory_time",
                         "pressure_high", "pressure_low", "time_high", "time_low"]

    num_dep_col_names = ["tidal_volume_inspiratory", "mean_airway_pressure", "peak_inspiratory_pressure",
                         "auto_peep", "plateau_pressure", 
                         "etco2_monitor", "compliance_dynamic", "minute_volume_set",
                         "tidal_volume_exhaled", "minute_volume"]

    num_all_col_names = num_set_col_names + num_dep_col_names

    # Distinct rows and pivot
    result_df = df.dropDuplicates(["EncounterID", "EventStartDTS", "EventCVCD"]) \
        .groupBy("PersonID", "EncounterID", "EventStartDTS") \
        .pivot("EventCVDSC") \
        .agg(F.first("ResultVal"))

    result_df = clean_names(result_df)

    # Convert numeric columns
    actual_num_cols = [col for col in num_all_col_names if col in result_df.columns]
    for col_name in actual_num_cols:
        result_df = result_df.withColumn(col_name, col(col_name).try_cast("float"))

    # Fill missing data - equivalent to the fill() operation in R
    window_spec = Window.partitionBy("PersonID", "EncounterID", "ventilator_mode").orderBy("EventStartDTS")

    actual_fill_cols = [col for col in num_set_col_names if col in result_df.columns] + ["ventilator_model"]
    for col_name in actual_fill_cols:
        result_df = result_df.withColumn(
            col_name,
            F.last(col(col_name), True).over(window_spec.rowsBetween(Window.unboundedPreceding, 0))
        ).withColumn(
            col_name,
            F.first(col(col_name), True).over(window_spec.rowsBetween(0, Window.unboundedFollowing))
        )

    # Calculate additional variables
    result_df = result_df.withColumn(
        "total_peep",
        col("set_positive_end_expiratory_pressure") + F.coalesce(col("auto_peep"), F.lit(0))
    )

    result_df = result_df.withColumn(
        "total_peep",
        when(col("total_peep") > col("peak_inspiratory_pressure"), None).otherwise(col("total_peep"))
    )

    result_df = result_df.withColumn(
        "driving_pressure",
        col("plateau_pressure") - col("total_peep")
    )

    result_df = result_df.withColumn(
        "static_compliance",
        F.round(
            F.try_divide(F.coalesce(col("tidal_volume_set"), col("tidal_volume_inspiratory")) , col("driving_pressure"))
        ).try_cast("integer")
    )

    # Select columns in the right order
    result_cols = ["PersonID", "EncounterID", "EventStartDTS",
                   "ventilator_model", "ventilator_mode"] + \
                  actual_num_cols + \
                  ["total_peep", "driving_pressure", "static_compliance"]

    remaining_cols = [c for c in result_df.columns if c not in result_cols]
    all_cols = result_cols + remaining_cols

    return result_df.select(*all_cols)

# COMMAND ----------

# MAGIC %md
# MAGIC ### ABGs

# COMMAND ----------

spark.sql(""" 
  SELECT 
    PersonID, EncounterID, 
    EventStartDTS,
    EventCVCD, RTRIM(EventCVDSC) EventCVDSC, 
    -- TODO catch those > 100 etc and munge to 100
    TRY_CAST(ResultVal AS FLOAT) ResultVal,
    ResultUnitCVDSC,
    SourceCVDSC, ResultStatusCVDSC
  FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || 'cerner_clinical_event') Event  
  WHERE EventCVCD IN (
    5101553, -- pH Art Temp C
    5101557, -- pCO2 Art Temp C
    5101561, -- pO2 Art Temp C
    5103173, -- HCO3 Art
    8348246 -- O2 Sat Meas Art
  )
;""", parameters).createOrReplaceTempView("icu_abg_events_v")

def abg_events_transform(df):
    result_df = df.dropDuplicates(["PersonID", "EncounterID", "EventStartDTS", "EventCVDSC"]) \
        .withColumn("ResultVal", F.round(F.col("ResultVal").try_cast("double"), 3)) \
        .groupBy("PersonID", "EncounterID", "EventStartDTS") \
        .pivot("EventCVDSC") \
        .agg(F.first("ResultVal"))

    result_df = clean_names(result_df)

    # Rename columns to match the pattern in R
    for column in result_df.columns:
        # Replace _temp_c$ with empty string
        new_name = re.sub(r"_temp_c$", "", column)
        # Replace _art$ with empty string
        new_name = re.sub(r"_art$", "", new_name)
        # Replace ^p_ with p
        new_name = re.sub(r"^p_", "p", new_name)

        if column != new_name:
            result_df = result_df.withColumnRenamed(column, new_name)

    result_df = result_df.withColumnRenamed("person_id", "PersonID") \
        .withColumnRenamed("encounter_id", "EncounterID") \
        .withColumnRenamed("event_start_dts", "EventStartDTS")

    return result_df

# COMMAND ----------

# MAGIC %md
# MAGIC ### O2 Delivery

# COMMAND ----------

spark.sql("""
SELECT 
    PersonID, EncounterID, 
    EventStartDTS,
    EventCVCD, RTRIM(EventCVDSC) EventCVDSC, ResultVal, ResultUnitCVDSC,
    TRY_CAST(ResultVal AS FLOAT) ResultValNUM,
    ResultUnitCVDisplayDSC,
    SourceCVDSC, ResultStatusCVDSC
FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || 'cerner_clinical_event') Event 
WHERE 
   EventCVCD IN (
                  703960, -- Oxygen Delivery Device
                  2700657, -- FIO2
                  703569 -- Oxygen Flow Rate
    )
    AND RTRIM(ResultVAL) <> ''
;""", parameters).createOrReplaceTempView("icu_o2_delivery_events_v")

# COMMAND ----------

def o2_delivery_transform(df):
    # Local function for recoding O2 delivery device
    def recode_o2_delivery_device(col_name):
        return (
            when(F.lower(col(col_name)).contains("room air"), "Room Air")
            .when(F.lower(col(col_name)).contains("ventilator"), "Ventilator")
            .when(F.lower(col(col_name)).rlike("(?i)BIPAP|CPAP|NIPPV"), "NIPPV")
            .when(F.lower(col(col_name)).contains("high flow nasal ca"), "High Flow Nasal Cannula")
            .when(F.lower(col(col_name)).rlike("(?i)hood|tent"), "Tent or Hood")
            .when(F.lower(col(col_name)).contains("trach "), "Trach Collar or Mask")
            .when(F.lower(col(col_name)).rlike("(?i)nasal cannula|reinforced nc"), "Nasal Cannula")
            .when(F.lower(col(col_name)).rlike("(?i)nrb|nonrebreather|non rebreather"), "Nonrebreather mask")
            .when(F.lower(col(col_name)).contains("mask"), "Mask")
            .when(F.lower(col(col_name)).contains("nc"), "Nasal Cannula")
            .otherwise("Other")
        )

    # Add daily event sequence
    window_spec = Window.partitionBy("PersonID", "EncounterID", "EventCVCD").orderBy("EventStartDTS")
    df = df.withColumn("Daily_Event_Sequence", F.row_number().over(window_spec))
    

    # Extract base O2 delivery events
    base_o2_delivery_events = df.filter(col("EventCVDSC") == "Oxygen Delivery Device") \
        .withColumn("o2_modality", recode_o2_delivery_device("ResultVal"))

    # Extract NRB events
    nrb_df = base_o2_delivery_events.filter(col("o2_modality") == "Nonrebreather mask") \
        .withColumn("plus_nrb", F.lit(1)) \
        .select("PersonID", "EncounterID", "EventStartDTS", "plus_nrb")

    # Join with base events
    o2_delivery_events = base_o2_delivery_events.join(
        nrb_df,
        ["PersonID", "EncounterID", "EventStartDTS"],
        "left"
    ).fillna({"plus_nrb": 0})

    # Extract other values and join back
    other_values = df.filter(col("EventCVDSC") != "Oxygen Delivery Device") \
        .dropDuplicates(["PersonID", "EncounterID", "EventStartDTS", "EventCVDSC"]) \
        .groupBy("PersonID", "EncounterID", "EventStartDTS") \
        .pivot("EventCVDSC") \
        .agg(F.first("ResultValNUM"))



    if "Oxygen Flow Rate" in other_values.columns and "FIO2" in other_values.columns:
        other_values = other_values.withColumnRenamed("Oxygen Flow Rate", "flow_rate") \
            .withColumnRenamed("FIO2", "fio2")

    result_df = other_values.join(
        o2_delivery_events,
        ["PersonID", "EncounterID", "EventStartDTS"],
        "right"
    )

    # Set FIO2 for room air
    result_df = result_df.withColumn("fio2", when(col("o2_modality") == "Room Air", 21).otherwise(col("fio2")))

    # Select columns
    result_df = result_df.select("PersonID", "EncounterID", "EventStartDTS", "o2_modality", "plus_nrb", "flow_rate",
                                 "fio2")

    # Fill values within groups
    window_spec = Window.partitionBy("PersonID", "EncounterID", "o2_modality").orderBy("EventStartDTS")

    result_df = result_df.withColumn(
        "flow_rate",
        F.last("flow_rate", True).over(window_spec.rowsBetween(Window.unboundedPreceding, 0))
    ).withColumn(
        "flow_rate",
        F.first("flow_rate", True).over(window_spec.rowsBetween(0, Window.unboundedFollowing))
    ).withColumn(
        "fio2",
        F.last("fio2", True).over(window_spec.rowsBetween(Window.unboundedPreceding, 0))
    ).withColumn(
        "fio2",
        F.first("fio2", True).over(window_spec.rowsBetween(0, Window.unboundedFollowing))
    )

    # Calculate calculated_fio2
    result_df = result_df.withColumn(
        "calculated_fio2",
        when(col("fio2").isNotNull(), col("fio2"))
        .when(col("flow_rate") <= 10, col("flow_rate") * 4 + 20)
        .when((col("flow_rate") > 10) & (col("flow_rate") <= 15), (col("flow_rate") - 10) * 10 + 50)
        .when(col("flow_rate") > 15, 100)
        .otherwise(None)
    )

    return result_df

# COMMAND ----------

# MAGIC %md
# MAGIC ### Proning

# COMMAND ----------


spark.sql("""
    SELECT PersonID, EncounterID, EventStartDTS, EventCVDSC, ResultVAL,
    CASE WHEN ResultVAL ILIKE '%prone%' THEN 'Proned' ELSE 'Supine' END AS patient_position
    FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || 'cerner_clinical_event') Event
    WHERE EventCVCD = 2542507 
;""", parameters).createOrReplaceTempView("icu_proning_v")

def proning_transform(df):
    # Calculate position changes
    window_spec = Window.partitionBy("EncounterID").orderBy("EventStartDTS")

    df = df.withColumn(
        "prev_position",
        F.lag("patient_position", 1).over(window_spec)
    ).withColumn(
        "position_change",
        col("prev_position") != col("patient_position")
    ).filter(col("position_change")) \
        .withColumn(
        "EventEndDTS",
        F.lead("EventStartDTS").over(window_spec)
    ).select("PersonID", "EncounterID", "patient_position", "EventStartDTS", "EventEndDTS")

    return df

# COMMAND ----------

# MAGIC %md
# MAGIC ## Lines

# COMMAND ----------

# MAGIC %md
# MAGIC ### Art Lines

# COMMAND ----------

spark.sql("""
SELECT 
  Event.PersonID, Event.EncounterID, Event.EventID, 
  Event.TransactionIdentifierTXT, 
  Event.ClinicalEventDynamicLabelID, LabelNM,
  EventEndDTS, Event.ValidFromDTS, Event.ValidUntilDTS,
  EventCVCD, EventCVDSC, EventTagTXT, ResultVal
FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || 'cerner_clinical_event') Event
LEFT JOIN IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || 'cerner_clinical_event_dynamic_label') EventDynamicLabel 
   ON Event.ClinicalEventDynamicLabelID = EventDynamicLabel.ClinicalEventDynamicLabelID
WHERE EventCVCD
        IN (
           435274978 -- ARTERIAL LINE ASSESSMENT COMPLETED:
           , 102280564 -- Arterial Line Activity: (insert, discontinue, assessment ???)
           , 957827725 -- Arterial Line Insertion Date/Time:
           , 102259856 -- Arterial Line Site:
           , 102250225 -- Arterial Line Laterality:
           , 102258453 -- Arterial Line Status:
           )
AND ResultStatusCVCD = 25 -- Auth (Verified)
;""", parameters).createOrReplaceTempView("icu_arterial_line_events_v")

# COMMAND ----------

def art_lines_transform(df):
    # Calculate transaction dates
    transaction_dates_df = df.groupBy("EncounterID", "TransactionIdentifierTXT") \
        .agg(F.min("EventEndDTS").alias("EventEndDTS"))

    # Join transaction dates back and select distinct records
    df = df.drop("EventEndDTS") \
        .join(transaction_dates_df, ["EncounterID", "TransactionIdentifierTXT"]) \
        .dropDuplicates(["PersonID", "EncounterID", "ClinicalEventDynamicLabelID", "EventCVCD", "EventEndDTS"])

    # Pivot the data
    observations_df = df.groupBy("PersonID", "EncounterID", "ClinicalEventDynamicLabelID",
                                 "TransactionIdentifierTXT", "EventEndDTS") \
        .pivot("EventCVDSC") \
        .agg(F.first("ResultVal"))

    observations_df = clean_names(observations_df, exclude = ["PersonID", "EncounterID", "EventEndDTS"])

    # Rename columns
    observations_df = observations_df \
        .withColumnRenamed("arterial_line_laterality", "laterality") \
        .withColumnRenamed("arterial_line_site", "site") \
        .withColumnRenamed("arterial_line_status", "status") \
        .withColumnRenamed("arterial_line_activity", "activity") \
        .withColumnRenamed("arterial_line_assessment_completed", "assessment") \
        .withColumnRenamed("arterial_line_insertion_date_time", "insertion_date_time") \
        .withColumn("line_id", col("clinical_event_dynamic_label_id"))

    # Select columns in proper order
    select_cols = ["PersonID", "EncounterID", "EventEndDTS", "line_id", "site",
                   "laterality", "activity", "status"]
    other_cols = [c for c in observations_df.columns if c not in select_cols]
    observations_df = observations_df.select(*(select_cols + other_cols)) \
        .filter(col("line_id").isNotNull())

    # Parse and convert insertion date time
    observations_df = observations_df.withColumn("insertion_date_time_raw", 
                                                 F.substring(col("insertion_date_time"), 3, 14))

    observations_df = observations_df.withColumn(
        "insertion_date_time",
        F.when(
            col("insertion_date_time").isNotNull(),
            F.regexp_replace(col("insertion_date_time_raw"), 
                    r"(\d{4})(\d{2})(\d{2})(\d{2})(\d{2})(\d{2})", 
                    r"$1-$2-$3T$4:$5:$6").try_cast("timestamp")
        ).otherwise(None)
    )

    # Fill in line details by ID
    window_spec = Window.partitionBy("line_id").orderBy("EventEndDTS")
    observations_df = observations_df \
        .withColumn("site", F.last("site", True).over(window_spec.rowsBetween(Window.unboundedPreceding, 0))) \
        .withColumn("site", F.first("site", True).over(window_spec.rowsBetween(0, Window.unboundedFollowing))) \
        .withColumn("laterality",
                    F.last("laterality", True).over(window_spec.rowsBetween(Window.unboundedPreceding, 0))) \
        .withColumn("laterality",
                    F.first("laterality", True).over(window_spec.rowsBetween(0, Window.unboundedFollowing)))

    # Handle the line status columns
    status_columns = ["transaction_identifier_txt"]


    # Process the status string into columns
    if "status" in observations_df.columns:
        line_status_df = observations_df.select("transaction_identifier_txt", "status") \
            .withColumn("status_array", F.split(col("status"), ", ")) \
            .withColumn("status_exploded", F.explode_outer("status_array")) \
            .filter(col("status_exploded") != "") \
            .withColumn("value", F.lit(True)) \
            .groupBy("transaction_identifier_txt") \
            .pivot("status_exploded") \
            .agg(F.first("value"))

        # Clean column names
        line_status_df = clean_names(line_status_df)

        # Rename columns to add status_ prefix
        for col_name in line_status_df.columns:
            if col_name != "transaction_identifier_txt":
                line_status_df = line_status_df.withColumnRenamed(col_name, f"status_{col_name}")

        # Create derived columns
        if "status_underdamped" in line_status_df.columns and "status_overdamped" in line_status_df.columns and "status_optimally_damped" in line_status_df.columns:
            line_status_df = line_status_df.withColumn(
                "status_damped",
                when(col("status_underdamped"), "under")
                .when(col("status_overdamped"), "over")
                .when(col("status_optimally_damped"), "optimally")
                .otherwise(None)
            )

        if "status_correlates_with_manual" in line_status_df.columns and "status_does_not_correlate_with_manual" in line_status_df.columns:
            line_status_df = line_status_df.withColumn(
                "status_correlates_with_manual",
                when(col("status_correlates_with_manual"), True)
                .when(col("status_does_not_correlate_with_manual"), False)
                .otherwise(None)
            )

        if "status_good_blood_return" in line_status_df.columns and "status_no_blood_return" in line_status_df.columns and "status_sluggish_blood_return" in line_status_df.columns:
            line_status_df = line_status_df.withColumn(
                "status_blood_return",
                when(col("status_good_blood_return"), "good")
                .when(col("status_no_blood_return"), "none")
                .when(col("status_sluggish_blood_return"), "sluggish")
                .otherwise(None)
            )

        if "status_flushes_easily" in line_status_df.columns and "status_does_not_flush" in line_status_df.columns:
            line_status_df = line_status_df.withColumn(
                "status_flushes",
                when(col("status_flushes_easily"), True)
                .when(col("status_does_not_flush"), False)
                .otherwise(None)
            )

        # Drop columns that are now represented in derived columns
        cols_to_drop = ["status_underdamped", "status_overdamped", "status_optimally_damped",
                        "status_does_not_correlate_with_manual",
                        "status_good_blood_return", "status_no_blood_return", "status_sluggish_blood_return",
                        "status_flushes_easily", "status_does_not_flush"]

        cols_to_drop = [col for col in cols_to_drop if col in line_status_df.columns]
        if cols_to_drop:
            line_status_df = line_status_df.drop(*cols_to_drop)

        # Join the status columns back to the main dataframe
        observations_df = observations_df.join(
            line_status_df,
            "transaction_identifier_txt",
            "left"
        )

    return observations_df

# COMMAND ----------

def art_lines_summary_transform(df):
    """
    Returns one row per line, with the initial assessment and summary data
    """
    observations_df = df
    # Get line details - use first observation for each line
    window_spec = Window.partitionBy("line_id").orderBy("EventEndDTS")
    line_details_df = observations_df.withColumn(
        "row_num",
        F.row_number().over(window_spec)
    ).filter(col("row_num") == 1).drop("row_num") \
        .withColumnRenamed("status", "initial_status") \
        .withColumnRenamed("activity", "initial_activity")

    # Calculate summary statistics for each line
    line_summary_df = observations_df.groupBy("line_id").agg(
        F.min("EventEndDTS").alias("first_observation"),
        F.max("EventEndDTS").alias("last_observation"),
        F.count("*").alias("observation_count"),
        F.countDistinct(F.date_format("EventEndDTS", "yyyy-MM-dd")).alias("days_observed")
    ).withColumn(
        "line_age_days",
        F.datediff(
            F.to_date(col("last_observation")),
            F.to_date(col("first_observation"))
        ) + 1
    )

    # Join details with summary
    lines_df = line_details_df.join(line_summary_df, "line_id")

    # Select appropriate columns
    select_cols = ["PersonID", "EncounterID",
                   "line_id", "insertion_date_time",
                   "site", "laterality", "initial_activity", "initial_status",
                   "first_observation", "last_observation", "observation_count", "days_observed", "line_age_days"]

    status_cols = [c for c in lines_df.columns if c.startswith("status_")]

    return lines_df.select(*(select_cols + status_cols))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Central Venous Catheters (borked)

# COMMAND ----------

spark.sql("""
-- Identified by the insertion date
SELECT 
  Event.PersonID, Event.EncounterID, Event.EventID, 
  Event.TransactionIdentifierTXT, 
  Event.ClinicalEventDynamicLabelID, LabelNM,
  EventEndDTS, Event.ValidFromDTS, Event.ValidUntilDTS,
  EventCVCD, EventCVDSC, EventTagTXT, ResultVal
FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || 'cerner_clinical_event') Event
LEFT JOIN IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || 'cerner_clinical_event_dynamic_label') EventDynamicLabel 
   ON Event.ClinicalEventDynamicLabelID = EventDynamicLabel.ClinicalEventDynamicLabelID
WHERE EventCVCD
    IN (
        -- CVAD LINE ASSESSMENT COMPLETED:
        102263361  -- CVAD Line Activity: (insert, discontinue, assessment ???)
        ,954076675  -- CVAD Line Insertion Date/Time:
        --,942364797  -- CVAD Site , no results?
        --,942364895  -- CVAD Line Site: , no results?
        ,102263330 -- CVAD Site:
        ,102270263  -- CVAD Line Laterality:
        ,102263352  -- CVAD Site Condition:
        ,102270297  -- CVAD Lumens
        --,3152952459 -- CVAD Access Type
        --,942364719 -- CVAD Access Type
        ,102263098 -- CVAD Access Type:
        )
AND ResultStatusCVCD = 25 -- Auth (Verified)
;""", parameters).createOrReplaceTempView("icu_cvc_events_v")


# COMMAND ----------

# MAGIC %md
# MAGIC ## Renal Replacement

# COMMAND ----------

spark.sql("""
    WITH ResultEvents AS (
    SELECT PersonID, EncounterID, EventStartDTS
        FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || 'cerner_clinical_event') Event
        WHERE EventCVCD = 823719643 -- CRRT Mode of Therapy
        AND RTRIM(ResultVAL) <> ''
    ) 
    SELECT 
        ResultEvents.PersonID, ResultEvents.EncounterID, ResultEvents.EventStartDTS,
        EventCVCD, RTRIM(EventCVDSC) EventCVDSC, ResultVal, ResultUnitCVDSC,
        TRY_CAST(ResultVal AS FLOAT) ResultValNUM,
        SourceCVDSC, ResultStatusCVDSC
    FROM ResultEvents
    JOIN IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || 'cerner_clinical_event') Event
        ON Event.EncounterID = ResultEvents.EncounterID 
            AND Event.EventStartDTS = ResultEvents.EventStartDTS
    WHERE RTRIM(ResultVAL) <> ''
    AND EventCVCD IN (
        -- 823719843, -- CRRT Comment
        823719643, -- CRRT Mode of Therapy
        823719703, -- CRRT Venous/Return Pressure
        823719693, -- CRRT Effluent Pressure
        823723423, -- CRRT Access Pressure
        -- 823733639, -- CRRT Filter/Tubing Set Up Change
        823719653, -- CRRT Ordered Blood Flow Rate
        823719663, -- CRRT Ordered Therapy Fluid/Dialysate
        823723423, -- CRRT Access Pressure
        823719693, -- CRRT Effluent Pressure
        823719703, -- CRRT Venous/Return Pressure
        823719733 -- CRRT Actual Blood Flow Rate
        -- 823719753 -- CRRT Actual Therapy Fluid/Dialysate ??
        )
;""", parameters).createOrReplaceTempView("icu_crrt_v")

def crrt_transform(df):
    cols_num = ["crrt_access_pressure", "crrt_actual_blood_flow_rate",
                "crrt_effluent_pressure", "crrt_ordered_blood_flow_rate",
                "crrt_venous_return_pressure", "crrt_ordered_therapy_fluid_dialysate"]

    df = df.orderBy("EncounterID", "EventCVDSC", "EventStartDTS") \
        .dropDuplicates(["PersonID", "EncounterID", "EventCVDSC", "EventStartDTS"]) \
        .groupBy("PersonID", "EncounterID", "EventStartDTS") \
        .pivot("EventCVDSC") \
        .agg(F.first("ResultVal"))

    df = clean_names(df)

    # Convert numeric columns
    actual_num_cols = [col for col in cols_num if col in df.columns]
    for col_name in actual_num_cols:
        df = df.withColumn(col_name, col(col_name).try_cast("integer"))

    # Rename columns
    for column in df.columns:
        if column.startswith("crrt_"):
            df = df.withColumnRenamed(column, column.replace("crrt_", ""))

    return df

# COMMAND ----------

# MAGIC %md
# MAGIC ## Meds and Fluids
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### I&Os (borked)

# COMMAND ----------

# `Orders`.`MedicationOrderID` is missing
spark.sql("""
  SELECT 
    EventIntakeOutputResult.PersonID, 
    EventIntakeOutputResult.EncounterID,
    EventIntakeOutputResult.ValidUntilDTS,
    IntakeOutputStatusCVDSC,
    Event.CatalogCVDSC, Event.CatalogCVDisplayDSC,
    EventIntakeOutputResult.EventID AS EventID,
    IntakeOutputVolumeNBR,
    EventIntakeOutputResult.ReferenceEventID AS IntakeOutputResultReferenceEventID,
    IntakeOutputTypeFlagCD, IntakeOutputStartDTS, IntakeOutputEndDTS,
    ReferenceEventCVCD, ReferenceEventCVDSC,
    -- Orders.AdministrationSiteDSC, Orders.MedicationDSC,
    CASE 
      WHEN IntakeOutputTypeFlagCD = 1 THEN 'Intake' 
      WHEN IntakeOutputTypeFlagCD = 2 THEN 'Output' END As IntakeOutputTypeFlagCDDSC,
    EventIntakeOutputResult.UpdateDTS
  FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || 'cerner_clinical_event_intake_output_result') EventIntakeOutputResult
    LEFT JOIN IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || 'cerner_clinical_event') Event
        ON Event.EventID = EventIntakeOutputResult.ReferenceEventID
        AND Event.ValidUntilDTS >= '2100-12-31'
    -- LEFT JOIN IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || 'cerner_orders_orders') Orders
    --    ON Event.OrderID = Orders.MedicationOrderID
  WHERE EventIntakeOutputResult.ValidUntilDTS >= '2100-12-30'
  AND IntakeOutputStatusCVDSC = 'Confirmed'
;""", parameters).createOrReplaceTempView("icu_intake_output_v")  


# COMMAND ----------

# MAGIC %md
# MAGIC ### Medication Administration
# MAGIC
# MAGIC This still needs cleaning, meds may be entered twice by status etc etc

# COMMAND ----------

spark.sql("""
SELECT 
  PatientID AS PersonID, 
  EncounterID,
  EDWPatientID,
  EDWAdministeringProviderID,
  AdministeringProviderID,
  MedicationAdministrationID::BIGINT MedicationAdministrationID, 
  MedicationOrderID::BIGINT MedicationOrderID, 
  MedicationOrderSourceDSC, 
  AdministrationDTS, 
  MedicationID, MedicationReferenceID, MedicationDSC, 
  RouteDSC, 
  StatusCD::NUMERIC::INT StatusCD, 
  StatusDSC, 
  DoseAMT, 
  TRY_CAST(DoseAMT AS numeric) AS DoseNBR,
  DoseUnitCD, 
  TRY_CAST(InfusionRateNBR AS numeric) InfusionRateNBR, 
  InfusionRateUnitDSC, 
  VolumeDoseAMT, 
  TRY_CAST(VolumeDoseAMT AS numeric) AS VolumeDoseNBR,
  VolumeUnitCD, 
  InitialVolumeNBR, 
  InfusedVolumeNBR
FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || 'shared_clinical_medication_administration')  MedicationAdministration
WHERE StatusCD::NUMERIC::INT NOT IN (
   31, -- In Error
   39, -- Unverified, Ordered
   738, -- Waste
   736 -- Rate Change
);""", parameters).createOrReplaceTempView("icu_med_admin_v")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reference

# COMMAND ----------

spark.sql("""
-- This version of the table has 100+ duplicate rows!
SELECT DISTINCT DateDTS::DATE DateDT, * EXCEPT (MSH_ETL_landing_file_name, MSH_ETL_dateAdded, MSH_ETL_batchID, BindingID, BindingNM, LastLoadDTS) FROM prd_lake_catalog.rawhealthcatalyst.shared_reference_standard_calendar shared_reference_standard_calendar
;""", parameters).createOrReplaceTempView("icu_reference_calendar_v")

# COMMAND ----------

# MAGIC %md
# MAGIC # Build

# COMMAND ----------

# MAGIC %md
# MAGIC ## Build Cohort

# COMMAND ----------

parameters = dbutils.widgets.getAll()
parameters["registry_path"] = ".".join([parameters.get("target_catalog"), parameters.get("target_schema"), parameters.get("target_table_prefix")])
materialized_cohort_path = f"{parameters['registry_path']}icu_base_cohort"

import logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

materialize_cohort(spark=spark, parameters=parameters, force=True)

builds = dict(
    icu_patients_v = [],
    icu_encounters_v = [],
    icu_location_history_v = [],
    # Evals
    icu_code_status_events_v = [code_status_transform],    
    # Vitals
    icu_gcs_events_v = [],
    icu_vital_signs_v = [],
    icu_height_weight_v = [height_weight_transform],
    # Lab tests
    icu_lab_tests_v = [],
    # O2/Vent
    icu_vent_events_v = [transform_vent_events],
    icu_o2_delivery_events_v = [o2_delivery_transform], 
    icu_abg_events_v = [abg_events_transform],
    icu_proning_v = [proning_transform],
    # Lines
    icu_arterial_line_events_v = [art_lines_transform, art_lines_summary_transform],
    icu_cvc_events_v = [_stub_skip_transform], #TODO - still needs transformations
    # Renal Replacement
    icu_crrt_v = [crrt_transform],
    # Meds and Fluids
    icu_med_admin_v = [],
    icu_intake_output_v = []
)

for source, transformations in builds.items():
    logger.info(f"Materializing for {source}")
    materialize(spark=spark,
                parameters=parameters,
                source=source, 
                transformations=transformations,
                cohort_view= materialized_cohort_path,
                show=False, 
                force_raw=dbutils.widgets.get("force_raw_rebuild") == "True", 
                force_transformed=dbutils.widgets.get("force_transformed_rebuild") == "True"
                )