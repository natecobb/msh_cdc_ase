
You must have `nbstripout` installed. Use `pipx install nbstripout` to install it. This will fire on every `git commit` and strip output from any Jupyter Notebooks.


## CDC ASE

The CDC Adult Sepsis Event (ASE) case finder is a surveillance algorithm designed to consistently identify adult patients with presumed serious infection and concurrent organ dysfunction using routinely available EHR data. Unlike clinical definitions such as Sepsis-3, the ASE is optimized for retrospective epidemiology and quality measurement: it relies on objective markers like blood culture orders, sustained antibiotic administration, and evidence of new organ dysfunction, making it reproducible across institutions without relying on clinician documentation. For a data scientist, the case finder provides a rule-based framework to flag candidate sepsis hospitalizations in a way that balances sensitivity and comparability across populations.

### Data points required

	•	Patient age (≥18 years)
	•	Blood culture orders (date/time)
	•	Antibiotic administration (start, duration ≥4 consecutive days or until death/discharge/transfer)
	•	Laboratory values indicating organ dysfunction (e.g., creatinine, bilirubin, platelets, INR)
	•	Vital signs (hypotension, vasopressor use, mechanical ventilation)
	•	Timing of organ dysfunction relative to infection (within ±2 days of culture collection)
	•	Admission/discharge dates (to define hospitalization window)
	•	Mortality status (in-hospital death vs survival)

## OpenSEP
OpenSEP (Open Sepsis Phenotyping) is an open-source framework that operationalizes the Sepsis-3 definition in EHR data. It provides a standardized Minimal Sepsis Data Model (MSDM) and reproducible algorithms to detect suspicion of infection (SOI) and organ dysfunction (SOFA/qSOFA-based response to infection, RTI). By harmonizing disparate data sources into a consistent schema, OpenSEP enables transparent and cross-site comparable labeling of sepsis onset times, severity, and qualifying antibiotic days. For data scientists, the value is a reproducible sepsis phenotyping pipeline that can plug directly into analytic or modeling workflows without reinventing the logic for sepsis case identification.

### Required data points

	•	ADT / encounters: patient_id, admission/discharge times, ICU flags
	•	Labs & vitals: PaO₂, FiO₂ (or O₂ flow if FiO₂ unavailable), platelets, bilirubin, creatinine, mean arterial pressure (MAP), Glasgow Coma Scale (GCS), respiratory rate, blood pressure, mental status proxies
	•	Antibiotics: medication administrations with timestamps, route (IV/PO), “new” antibiotic status
	•	Cultures: order/collection timestamps, specimen type (blood, urine, etc.)
	•	Vasopressors: drug name, timestamp, dose/route
	•	Mechanical ventilation: ventilation events (invasive or NIPPV), start/stop times
	•	Urine output: volume, timestamps
	•	(Optional) Demographics: age, sex, other baseline covariates (used for qualifying antibiotic day denominator)
