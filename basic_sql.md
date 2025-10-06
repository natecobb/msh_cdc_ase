# ASE Data Point Extraction SQL Guide

This document describes how to retrieve each Adult Sepsis Event (ASE) data element
from the raw enterprise data warehouse tables. Queries follow the conventions in
`artifacts/1 - build_base_tables.py`: Spark SQL syntax, parameterized catalog
and schema, and direct access to source facts rather than derived views.

```
IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || '<table_name>')
```


is used to resolve fully qualified table names. 

This should translate usually to: `prd_lake_catalog.hcat.table_name`


## Population and Encounter Context

### Adult inpatient encounters

Restrict the analytic cohort to adult hospitalizations (≥18 years) and emergency
department deaths that carry inpatient-level care.

```sql
WITH encounter_base AS (
  SELECT
    e.EncounterID,
    e.PersonID,
    e.EncounterClassCVDSC,
    e.EncounterStartDTS,
    e.EncounterEndDTS,
    e.AdmitTypeCVDSC,
    e.AdmitSourceCVDSC,
    e.DischargeDispositionCVDSC,
    e.DischargeToLocationCVDSC,
    p.EDWPatientID,
    p.BirthDTS,
    p.DeathDTS
  FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' ||
                  'shared_clinical_encounter') e
  JOIN IDENTIFIER(:source_catalog || '.' || :source_schema || '.' ||
                  'shared_person_patient') p
    ON e.PersonID = p.PatientID
  WHERE e.EncounterClassCVDSC IN ('Inpatient', 'Observation', 'Emergency')
)
SELECT *
FROM encounter_base
WHERE FLOOR(months_between(EncounterStartDTS, BirthDTS) / 12) >= 18
  OR (EncounterClassCVDSC = 'Emergency' AND DeathDTS IS NOT NULL);
```

### Admission and discharge timeline

Create a date-level calendar to align blood culture windows, antimicrobial
sequences, and organ dysfunction criteria.

```sql
WITH encounter_dates AS (
  SELECT
    EncounterID,
    PersonID,
    CAST(EncounterStartDTS AS DATE) AS admit_dt,
    CAST(EncounterEndDTS AS DATE)   AS discharge_dt
  FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' ||
                  'shared_clinical_encounter')
),
calendar AS (
  SELECT DateDT
  FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' ||
                  'shared_reference_standard_calendar')
)
SELECT
  ed.EncounterID,
  ed.PersonID,
  cal.DateDT AS hospital_dt,
  datediff(cal.DateDT, ed.admit_dt) + 1 AS encounter_day_number
FROM encounter_dates ed
JOIN calendar cal
  ON cal.DateDT BETWEEN ed.admit_dt AND ed.discharge_dt;
```

### Mortality status and discharge disposition

Determine in-hospital death, hospice discharge, or transfer disposition for ASE
outcomes.

```sql
SELECT
  e.EncounterID,
  e.PersonID,
  e.EncounterStartDTS,
  e.EncounterEndDTS,
  e.DischargeDispositionCVDSC,
  e.DischargeToLocationCVDSC,
  pp.DeceasedDTS,
  CASE
    WHEN pp.DeceasedDTS BETWEEN e.EncounterStartDTS AND e.EncounterEndDTS
      THEN 1 ELSE 0
  END AS died_during_encounter,
  CASE
    WHEN e.DischargeDispositionCVDSC ILIKE '%HOSPICE%' THEN 1 ELSE 0
  END AS discharged_to_hospice
FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' ||
                'cerner_encounter_encounter') e
LEFT JOIN IDENTIFIER(:source_catalog || '.' || :source_schema || '.' ||
                     'cerner_person_person') pp
  ON pp.PersonID = e.PersonID;
```

## Criterion 1: Presumed Infection

### Blood culture collection

Capture qualifying blood, AFB, and fungal cultures. Deduplicate by accession and
collection timestamp.

```sql
WITH blood_culture_raw AS (
  SELECT
    lr.PersonID,
    lr.EncounterID,
    lr.LabResultID,
    lr.OrderID,
    lr.CollectedDTS,
    lr.ResultDTS,
    lr.ComponentCD,
    lr.ComponentDSC,
    lr.ValueTXT,
    lr.LabResultSourceDSC,
    lr.OrderSourceDSC
  FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' ||
                  'shared_clinical_lab_result') lr
  WHERE lr.LabResultSourceDSC IN ('Microbiology', 'Blood Culture')
     OR lower(lr.ComponentDSC) LIKE '%blood culture%'
)
SELECT
  PersonID,
  EncounterID,
  LabResultID,
  OrderID,
  CollectedDTS AS blood_culture_dts,
  ResultDTS,
  ComponentCD,
  ComponentDSC,
  ValueTXT
FROM blood_culture_raw
QUALIFY row_number() OVER (
          PARTITION BY EncounterID, OrderID, CollectedDTS
          ORDER BY LabResultID
        ) = 1;
```

### Qualifying antimicrobial days (QAD)

Identify systemic antimicrobials, normalize generic names, mark new starts when
no dose occurred in the prior 2 calendar days, and enforce the parenteral dose
requirement.

```sql
WITH antimicrobial_catalog AS (
  SELECT 'VANCOMYCIN' AS medication_normalized UNION ALL
  SELECT 'PIPERACILLIN/TAZOBACTAM' UNION ALL
  SELECT 'CEFEPIME' UNION ALL
  SELECT 'MEROPENEM' UNION ALL
  SELECT 'LEVOFLOXACIN'
  -- extend with full Appendix A list
),
med_admin_filtered AS (
  SELECT
    ma.PersonID,
    ma.EncounterID,
    ma.MedicationAdministrationID,
    ma.MedicationOrderID,
    upper(ma.MedicationDSC) AS medication_dsc,
    upper(ma.RouteDSC)      AS route_dsc,
    ma.AdministrationDTS,
    ma.StatusDSC
  FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' ||
                  'shared_clinical_medication_administration') ma
  JOIN antimicrobial_catalog ac
    ON upper(ma.MedicationDSC) = ac.medication_normalized
  WHERE COALESCE(ma.StatusDSC, 'Given') NOT IN
        ('In Error', 'Unverified, Ordered', 'Waste', 'Rate Change')
),
normalized_med AS (
  SELECT
    PersonID,
    EncounterID,
    MedicationAdministrationID,
    CASE
      WHEN medication_dsc = 'VANCOMYCIN' THEN concat(
        medication_dsc,
        '_',
        CASE
          WHEN route_dsc IN ('IV', 'INTRAVENOUS', 'IM', 'INTRAMUSCULAR')
            THEN 'IV'
          ELSE 'PO'
        END
      )
      ELSE medication_dsc
    END AS antimicrobial_key,
    CASE
      WHEN route_dsc IN ('IV', 'INTRAVENOUS', 'IM', 'INTRAMUSCULAR')
        THEN 'PARENTERAL'
      ELSE 'ENTERAL'
    END AS route_group,
    AdministrationDTS,
    DATE(AdministrationDTS) AS admin_dt
  FROM med_admin_filtered
),
sequenced AS (
  SELECT
    *,
    lag(AdministrationDTS) OVER (
      PARTITION BY EncounterID, antimicrobial_key
      ORDER BY AdministrationDTS
    ) AS prev_admin_dts
  FROM normalized_med
),
new_antimicrobial_flags AS (
  SELECT
    EncounterID,
    admin_dt,
    route_group,
    CASE
      WHEN prev_admin_dts IS NULL
        OR prev_admin_dts < AdministrationDTS - INTERVAL 2 DAYS
      THEN 1 ELSE 0
    END AS is_new_start
  FROM sequenced
),
qualifying_days AS (
  SELECT
    EncounterID,
    admin_dt,
    max(CASE WHEN route_group = 'PARENTERAL' THEN 1 ELSE 0 END) AS has_iv,
    max(is_new_start) AS has_new_start
  FROM new_antimicrobial_flags
  GROUP BY EncounterID, admin_dt
)
SELECT *
FROM qualifying_days
WHERE has_new_start = 1;
```

Tie QADs to blood cultures and enforce the ±2 day window.

```sql
WITH blood_cultures AS (
  SELECT EncounterID,
         CollectedDTS,
         DATE(CollectedDTS) AS culture_dt
  FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' ||
                  'shared_clinical_lab_result')
  WHERE LabResultSourceDSC IN ('Microbiology', 'Blood Culture')
),
qad_in_window AS (
  SELECT
    bc.EncounterID,
    bc.CollectedDTS AS blood_culture_dts,
    COUNT(*) FILTER (
      WHERE qd.admin_dt BETWEEN bc.culture_dt - INTERVAL 2 DAYS
                             AND bc.culture_dt + INTERVAL 2 DAYS
    ) AS qad_count,
    max(qd.has_iv) FILTER (
      WHERE qd.admin_dt BETWEEN bc.culture_dt - INTERVAL 2 DAYS
                             AND bc.culture_dt + INTERVAL 2 DAYS
    ) AS has_parenteral_day
  FROM blood_cultures bc
  JOIN qualifying_days qd
    ON bc.EncounterID = qd.EncounterID
  GROUP BY bc.EncounterID, bc.CollectedDTS
)
SELECT *
FROM qad_in_window
WHERE qad_count >= 4 AND has_parenteral_day = 1;
```

## Criterion 2: Organ Dysfunction (±2 day window)

### New vasopressor initiation

Identify vasopressors administered on or after hospital arrival. A new start is
flagged when the same agent was absent in the prior calendar day. Exclude
peri-operative doses by filtering operating-room locations via
`cerner_encounter_location_history` if needed.

```sql
WITH vasopressor_ref AS (
  SELECT 'NOREPINEPHRINE' AS medication_dsc UNION ALL
  SELECT 'EPINEPHRINE' UNION ALL
  SELECT 'PHENYLEPHRINE' UNION ALL
  SELECT 'DOPAMINE' UNION ALL
  SELECT 'VASOPRESSIN'
),
vaso_admin AS (
  SELECT
    ma.PersonID,
    ma.EncounterID,
    upper(ma.MedicationDSC) AS medication_dsc,
    ma.AdministrationDTS,
    DATE(ma.AdministrationDTS) AS admin_dt,
    lag(DATE(ma.AdministrationDTS)) OVER (
      PARTITION BY ma.EncounterID, upper(ma.MedicationDSC)
      ORDER BY ma.AdministrationDTS
    ) AS prev_admin_dt
  FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' ||
                  'shared_clinical_medication_administration') ma
  JOIN vasopressor_ref vr
    ON upper(ma.MedicationDSC) = vr.medication_dsc
  WHERE upper(ma.RouteDSC) IN ('IV', 'INTRAVENOUS')
    AND COALESCE(ma.StatusDSC, 'Given') NOT IN
        ('In Error', 'Unverified, Ordered', 'Waste')
)
SELECT
  PersonID,
  EncounterID,
  AdministrationDTS AS vasopressor_start_dts,
  medication_dsc
FROM vaso_admin
WHERE prev_admin_dt IS NULL
   OR prev_admin_dt < admin_dt - 1;
```

### Mechanical ventilation initiation

Use ventilator mode documentation from `cerner_clinical_event` to mark the first
invasive mode within the blood culture window. Mode text that contains
'non-invasive' is skipped.

```sql
WITH vent_modes AS (
  SELECT
    Event.PersonID,
    Event.EncounterID,
    Event.EventStartDTS,
    RTRIM(Event.ResultVal) AS mode_val,
    row_number() OVER (
      PARTITION BY Event.EncounterID
      ORDER BY Event.EventStartDTS
    ) AS mode_seq
  FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' ||
                  'cerner_clinical_event') Event
  WHERE Event.EventCVCD = 2796635
    AND RTRIM(Event.ResultVal) <> ''
    AND upper(Event.ResultVal) NOT LIKE '%NON-INVASIVE%'
)
SELECT
  PersonID,
  EncounterID,
  EventStartDTS AS vent_start_dts,
  mode_val
FROM vent_modes
WHERE mode_seq = 1;
```

If procedure codes are preferred, filter the procedure fact table (e.g., the
local ICD-10/CPT repository) to the code set {5A1935Z, 5A1945Z, 5A1955Z, 94002,
94003, 94004, 94656, 94657} and join on encounter.

### Acute renal dysfunction

Detect serum creatinine doubling or eGFR decrease ≥50% within the ±2 day window
around each blood culture. Baseline is the minimum creatinine (or maximum eGFR)
inside that window.

```sql
WITH blood_cultures AS (
  SELECT EncounterID,
         CollectedDTS,
         DATE(CollectedDTS) AS culture_dt
  FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' ||
                  'shared_clinical_lab_result')
  WHERE LabResultSourceDSC IN ('Microbiology', 'Blood Culture')
),
creatinine_labs AS (
  SELECT
    lr.PersonID,
    lr.EncounterID,
    lr.ResultDTS,
    lr.ValueNBR AS creatinine_mg_dl
  FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' ||
                  'shared_clinical_lab_result') lr
  WHERE lr.ComponentCD IN (<CREATININE_COMPONENT_CODES>)
    AND lr.ValueNBR IS NOT NULL
),
creatinine_window AS (
  SELECT
    cl.EncounterID,
    bc.CollectedDTS AS blood_culture_dts,
    MIN(cl.creatinine_mg_dl) AS baseline_creatinine
  FROM creatinine_labs cl
  JOIN blood_cultures bc
    ON cl.EncounterID = bc.EncounterID
   AND cl.ResultDTS BETWEEN bc.CollectedDTS - INTERVAL 2 DAYS
                         AND bc.CollectedDTS + INTERVAL 2 DAYS
  GROUP BY cl.EncounterID, bc.CollectedDTS
),
creatinine_elevations AS (
  SELECT
    cl.EncounterID,
    bc.CollectedDTS AS blood_culture_dts,
    cl.ResultDTS AS dysfunction_dts,
    cl.creatinine_mg_dl,
    cw.baseline_creatinine
  FROM creatinine_labs cl
  JOIN blood_cultures bc
    ON cl.EncounterID = bc.EncounterID
   AND cl.ResultDTS BETWEEN bc.CollectedDTS - INTERVAL 2 DAYS
                         AND bc.CollectedDTS + INTERVAL 2 DAYS
  JOIN creatinine_window cw
    ON cw.EncounterID = cl.EncounterID
   AND cw.blood_culture_dts = bc.CollectedDTS
)
SELECT *
FROM creatinine_elevations
WHERE creatinine_mg_dl >= 2 * baseline_creatinine;
```

For eGFR, replace the component code set and require a 50% decline from the
window maximum:

```sql
WITH egfr_baseline AS (
  SELECT
    lr.EncounterID,
    bc.CollectedDTS AS blood_culture_dts,
    MAX(lr.ValueNBR) AS egfr_baseline
  FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' ||
                  'shared_clinical_lab_result') lr
  JOIN blood_cultures bc
    ON lr.EncounterID = bc.EncounterID
   AND lr.ResultDTS BETWEEN bc.CollectedDTS - INTERVAL 2 DAYS
                         AND bc.CollectedDTS + INTERVAL 2 DAYS
  WHERE lr.ComponentCD IN (<EGFR_COMPONENT_CODES>)
    AND lr.ValueNBR IS NOT NULL
  GROUP BY lr.EncounterID, bc.CollectedDTS
)
SELECT
  lr.EncounterID,
  bc.CollectedDTS AS blood_culture_dts,
  lr.ResultDTS AS dysfunction_dts,
  lr.ValueNBR AS egfr_value,
  eb.egfr_baseline
FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' ||
                'shared_clinical_lab_result') lr
JOIN blood_cultures bc
  ON lr.EncounterID = bc.EncounterID
 AND lr.ResultDTS BETWEEN bc.CollectedDTS - INTERVAL 2 DAYS
                       AND bc.CollectedDTS + INTERVAL 2 DAYS
JOIN egfr_baseline eb
  ON eb.EncounterID = lr.EncounterID
 AND eb.blood_culture_dts = bc.CollectedDTS
WHERE lr.ComponentCD IN (<EGFR_COMPONENT_CODES>)
  AND lr.ValueNBR <= 0.5 * eb.egfr_baseline;
```

### Hyperbilirubinemia

Baseline total bilirubin is the lowest value in the window; the qualifying value
is ≥2 mg/dL and ≥50% above baseline.

```sql
WITH bili_baseline AS (
  SELECT
    lr.EncounterID,
    bc.CollectedDTS AS blood_culture_dts,
    MIN(lr.ValueNBR) AS baseline_bili
  FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' ||
                  'shared_clinical_lab_result') lr
  JOIN blood_cultures bc
    ON lr.EncounterID = bc.EncounterID
   AND lr.ResultDTS BETWEEN bc.CollectedDTS - INTERVAL 2 DAYS
                         AND bc.CollectedDTS + INTERVAL 2 DAYS
  WHERE lr.ComponentCD IN (<BILIRUBIN_COMPONENT_CODES>)
    AND lr.ValueNBR IS NOT NULL
  GROUP BY lr.EncounterID, bc.CollectedDTS
)
SELECT
  lr.EncounterID,
  bc.CollectedDTS AS blood_culture_dts,
  lr.ResultDTS AS dysfunction_dts,
  lr.ValueNBR AS bilirubin_mg_dl,
  bb.baseline_bili
FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' ||
                'shared_clinical_lab_result') lr
JOIN blood_cultures bc
  ON lr.EncounterID = bc.EncounterID
 AND lr.ResultDTS BETWEEN bc.CollectedDTS - INTERVAL 2 DAYS
                       AND bc.CollectedDTS + INTERVAL 2 DAYS
JOIN bili_baseline bb
  ON bb.EncounterID = lr.EncounterID
 AND bb.blood_culture_dts = bc.CollectedDTS
WHERE lr.ComponentCD IN (<BILIRUBIN_COMPONENT_CODES>)
  AND lr.ValueNBR >= 2
  AND lr.ValueNBR >= 1.5 * bb.baseline_bili;
```

### Thrombocytopenia

Baselines use the highest platelet count ≥100 ×10⁹/L inside the window. A
qualifying drop is <100 ×10⁹/L and ≥50% lower than baseline.

```sql
WITH platelet_baseline AS (
  SELECT
    lr.EncounterID,
    bc.CollectedDTS AS blood_culture_dts,
    MAX(lr.ValueNBR) AS baseline_platelet
  FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' ||
                  'shared_clinical_lab_result') lr
  JOIN blood_cultures bc
    ON lr.EncounterID = bc.EncounterID
   AND lr.ResultDTS BETWEEN bc.CollectedDTS - INTERVAL 2 DAYS
                         AND bc.CollectedDTS + INTERVAL 2 DAYS
  WHERE lr.ComponentCD IN (<PLATELET_COMPONENT_CODES>)
    AND lr.ValueNBR IS NOT NULL
  GROUP BY lr.EncounterID, bc.CollectedDTS
  HAVING MAX(lr.ValueNBR) >= 100
)
SELECT
  lr.EncounterID,
  bc.CollectedDTS AS blood_culture_dts,
  lr.ResultDTS AS dysfunction_dts,
  lr.ValueNBR AS platelet_count,
  pb.baseline_platelet
FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' ||
                'shared_clinical_lab_result') lr
JOIN blood_cultures bc
  ON lr.EncounterID = bc.EncounterID
 AND lr.ResultDTS BETWEEN bc.CollectedDTS - INTERVAL 2 DAYS
                       AND bc.CollectedDTS + INTERVAL 2 DAYS
JOIN platelet_baseline pb
  ON pb.EncounterID = lr.EncounterID
 AND pb.blood_culture_dts = bc.CollectedDTS
WHERE lr.ComponentCD IN (<PLATELET_COMPONENT_CODES>)
  AND lr.ValueNBR < 100
  AND lr.ValueNBR <= 0.5 * pb.baseline_platelet;
```

### Serum lactate (optional criterion)

Track the maximum lactate inside the window to support optional reporting.

```sql
SELECT
  lr.EncounterID,
  bc.CollectedDTS AS blood_culture_dts,
  MAX(lr.ValueNBR) AS lactate_max
FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' ||
                'shared_clinical_lab_result') lr
JOIN blood_cultures bc
  ON lr.EncounterID = bc.EncounterID
 AND lr.ResultDTS BETWEEN bc.CollectedDTS - INTERVAL 2 DAYS
                       AND bc.CollectedDTS + INTERVAL 2 DAYS
WHERE lr.ComponentCD IN (<LACTATE_COMPONENT_CODES>)
  AND lr.ValueNBR IS NOT NULL
GROUP BY lr.EncounterID, bc.CollectedDTS;
```

### Mean arterial pressure (supporting hypotension logic)

Mean arterial pressure (MAP) is useful for clinical review and for validating
vasopressor starts. Extract continuous or discrete MAP observations.

```sql
SELECT
  Event.PersonID,
  Event.EncounterID,
  Event.EventStartDTS,
  CAST(Event.ResultVal AS DOUBLE) AS map_mm_hg
FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' ||
                'cerner_clinical_event') Event
WHERE Event.EventCVCD IN (
        703306,      -- MAP, Automated
        102224111,   -- MAP, Manual
        4170471,     -- MAP, A-line 1
        1149558205   -- MAP, A-line 2
      )
  AND Event.AuthenticFlagCD = 1
  AND Event.ValidUntilDTS > '2100-01-01'
  AND RTRIM(Event.ResultVal) <> '';
```

## Aligning organ dysfunction to the infection window

Combine the above data points to confirm ASE events—blood culture plus ≥4 QADs
with at least one organ dysfunction within ±2 days.

```sql
WITH cultures AS (
  SELECT EncounterID,
         CollectedDTS,
         DATE(CollectedDTS) AS culture_dt
  FROM blood_culture_table
),
qad_counts AS (
  SELECT EncounterID,
         CollectedDTS,
         qad_count,
         has_parenteral_day
  FROM qad_in_window
),
organ_dysfunction AS (
  SELECT EncounterID,
         dysfunction_dts,
         'VASOPRESSOR' AS dysfunction_type
  FROM vasopressor_events
  UNION ALL
  SELECT EncounterID,
         vent_start_dts,
         'MECHANICAL_VENTILATION'
  FROM vent_events
  UNION ALL
  SELECT EncounterID,
         dysfunction_dts,
         'CREATININE_DOUBLING'
  FROM creatinine_elevations
  UNION ALL
  SELECT EncounterID,
         dysfunction_dts,
         'EGFR_DROP'
  FROM egfr_events
  UNION ALL
  SELECT EncounterID,
         dysfunction_dts,
         'BILIRUBIN_RISE'
  FROM bili_events
  UNION ALL
  SELECT EncounterID,
         dysfunction_dts,
         'THROMBOCYTOPENIA'
  FROM platelet_events
)
SELECT
  c.EncounterID,
  c.CollectedDTS AS blood_culture_dts,
  o.dysfunction_type,
  o.dysfunction_dts
FROM cultures c
JOIN qad_counts q
  ON c.EncounterID = q.EncounterID
 AND c.CollectedDTS = q.CollectedDTS
JOIN organ_dysfunction o
  ON o.EncounterID = c.EncounterID
 AND o.dysfunction_dts BETWEEN c.CollectedDTS - INTERVAL 2 DAYS
                           AND c.CollectedDTS + INTERVAL 2 DAYS
WHERE q.qad_count >= 4
  AND q.has_parenteral_day = 1;
```

The resulting set contains all qualifying ASE events. Apply repeat infection
timeframe rules or encounter-level deduplication per the surveillance protocol.
