"""
Contrôles qualité Great Expectations sur un échantillon Silver (Parquet local).
Lancé depuis le venv Windows.
"""
import glob
import great_expectations as gx
import pandas as pd

files = glob.glob("data/silver/_sample/silver_sample.parquet/*.parquet")
df = pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)
print(f"Échantillon chargé : {len(df)} lignes")

context = gx.get_context()
ds = context.sources.pandas_default.read_dataframe(df)

ds.expect_column_to_exist("transaction_id")
ds.expect_column_values_to_not_be_null("transaction_id")
ds.expect_column_values_to_be_unique("transaction_id")
ds.expect_column_values_to_be_between("amount", min_value=0.01)
ds.expect_column_values_to_be_in_set("is_fraud", [0, 1])
ds.expect_column_values_to_be_in_set(
    "country", ["MA","FR","ES","US","DE","GB","IT","CA","BR","NG"]
)
ds.expect_column_values_to_not_be_null("timestamp")

result = ds.validate()

print(f"SUCCESS = {result['success']}")
print(f"NB_ATTENTES = {len(result['results'])}")
for r in result['results']:
    exp = r['expectation_config']['expectation_type']
    ok = r['success']
    print(f"  - {exp} : {'OK' if ok else 'ECHEC'}")

if not result["success"]:
    raise SystemExit("Controles qualite echoues")