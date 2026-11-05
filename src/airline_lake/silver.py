'''
General plan:
1. Ingest the Parquet file using Pandas
2. Verify the batch and file
3. Perform validation and standardization row by row, inspecting each column separately using Pandas and a new schema to add the excess fields.
4. Use the reference labels and add to the rows accordingly based on IDs.
5. Save the validated rows into the Pandas Dataframe and the rejected row into a jsonl file with the rejection reason
6. Export the Dataframe as a Parquet file with Pandas as well as the rejections jsonl file.
'''
