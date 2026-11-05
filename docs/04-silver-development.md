# Reading the Module
`ingest.py` is where the raw and bronze stages occurred.

# What Silver does

- Validate Boolean flags
- Verify numerical data to conform against the set rules
- Join reference labels (airport/carrier reference data) into the datasets
- Standardize the analytical fields
- Reject rows that fail validation and standardization

## Output
`silver.py`, if ran successfully with a good file, should output two files. The first file is a Parquet file of the validated and standardized datasets which include
the joined reference labels. The field names are canonicalized 
The second is a jsonl file that contains all of the rejected records as well as their reasons for rejection.

### The Validated Datasets

| Canonical Field | Source/Derivation | Type | Rule |
| --- | --- | --- | --- |
| `flight_date` | FlightDate | DATE | **Required** & Within the requested month |
| `carrier_id` | DOT_ID_Reporting_Airline | INTEGER | **Required** & > 0 |
| `origin_airport_id` | OriginAirportID | INTEGER | **Required** & > 0 |
| `dest_airport_id` | DestAirportID | INTEGER | **Required** & > 0 |
| `flight_number` | Flight_Number_Reporting_Airline | VARCHAR | For inspection |
| `cancelled` | Cancelled | BOOLEAN | Source must be either 0 or 1 |
| `diverted` | Diverted | BOOLEAN | Source must be either 0 or 1 |
| `arr_delay_minutes` | ArrDelay | DOUBLE | |
| `arrival_eligible` | `cancelled`, `diverted`, and `arr_delay_minutes` | BOOLEAN | |
| `[year, month]` | `flight_date` | INTEGER partition | Consistent with the requested period |
| `batch_id` | Pipeline metadata | VARCHAR | **Required** |
| `run_id` | Pipeline metadata | VARCHAR | **Required** |
| `record_id` | Pipeline metadata | VARCHAR | **Required** |
| `carrier_name` | `data/reference/` | VARCHAR | |
| `origin_airport_name` | `data/reference/` | VARCHAR | |
| `dest_airport_name` | `data/reference/` | VARCHAR | |

### The Quarantine File
| 

# Methods
To accomplish the requirements, specifically joining reference labels, the pandas library is imported to join the reference labels into the datasets **as dataframes** as well as export the dataframe into a csv for the gold stage.

| Imported Methods | Description |

| New Methods | Description |
| --- | --- |
| `read_bronze()` | Upload the bronze Parquet dataset and verify the input batch |
| `validate()` | Performs the validation of a row and returns a converted row if successful |
| `add_labels()` | Called by `validate()`, this adds the carrier and airport labels to the row. If unsuccessful, it returns null in the appropriate place.

A successful `add_to_silver()` will call and return `StageResult(stage="silver")`.






# Unit Testing
