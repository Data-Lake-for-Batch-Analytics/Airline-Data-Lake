# Reading the Module
`ingest.py` is where the raw and bronze stages occurred. This file starts with `read_bronze()` which takes in a Parquet file outputted by `ingest.py`. Next important function called is `write_silver()`, which starts parsing and validating the dataset. Further functions assist in the validation and verification process.

# What Silver does
- Validate Boolean flags
- Verify numerical data to conform against the set rules
- Join reference labels (airport/carrier reference data) into the datasets
- Standardize the analytical fields
- Reject rows that fail validation and standardization

## Output
`silver.py`, if ran successfully with a good file, should output two files. The first file is a Parquet file of the validated and standardized datasets which include
the joined reference labels. The field names are canonicalized based on a schema. Below is the field breakdown for the silver dataset.

The second is a jsonl file that contains all of the rejected records as well as their reasons for rejection. Each row of the quarantine file consists of the contents of the rejected row, record position, stage, and reason for rejection. 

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
| `batch_id` | Pipeline metadata | VARCHAR | **Required** |
| `run_id` | Pipeline metadata | VARCHAR | **Required** |
| `record_id` | Pipeline metadata | VARCHAR | **Required** |
| `carrier_name` | `data/reference/label_refs.md` Line 1 | VARCHAR | |
| `origin_airport_name` | `data/reference/label_refs.md` Line 2 | VARCHAR | |
| `dest_airport_name` | `data/reference/label_refs.md` Line 2 | VARCHAR | |

# Methods
To accomplish the requirements, specifically joining reference labels, the Parquet dataset is ingested through PyArrow and, after validation and standardization, is saved as another separate Parquet file.

| Methods | Description |
| --- | --- |
| `read_bronze()` | Upload the bronze Parquet dataset and verify the input batch |
| `add_labels()` | Takes in the validated good rows of the bronze file and add the carrier & airport labels. This is also where the type conversions happen. |
| `validate_table()` | Performs the validation of a table, returning a table of the good rows and a list of bad rows |
| `write_silver()` | Stream verified rows with the labels (if it exists) and proper types into the silver Parquet file. It also adds bad rows to a quarantine jsonl file. |
| `find_reason()` | Takes in the table of bad rows and determine why those rows were rejected. |

A successful `build_silver()` will call and return `StageResult(stage="silver")`. The rejected rows are also stated to come from silver.
All of the names are attempted to be consistent with the previous stages.
The validation process checks on 3 important qualities to the row:
1. Is all the required fields filled and not null?
2. Are the carrier and airport IDs positive integers?
3. Are the boolean columns (cancelled and diverted) binary values?
If a row fails any of these checks, the entire row is rejected and excluded from the silver file. It is moved to the silver quarantine.

For adding labels, `label_refs.md` has two links on two separate lines. Both links do not load a webpage when opened. When opening the link, it downloads a specific csv file containing the ID-Label pairs of the carriers and airports, depending on which one is opened. For efficiency, the files are only downloaded once in the program. For ease, the method searches through the saved csvs for the pairs, which persists across calls as a method dot attribute.






# Unit Testing
In addition to this file and the silver code, there is a pytest file located at `tests/test_silver.py`. Within this file, there is one test for each method where multiple assertions happen.
To make this happen, the context method from `test_ingest.py` was moved to the testing file.
The testing is done over a bronze parquet version of `flights_tiny.csv`, which only includes 10 rows. This file is used to test all of the methods except `find_reasons()`, which is given a sample rejected row due to the method taking in a single dictionary and searching through that rather than taking a table.