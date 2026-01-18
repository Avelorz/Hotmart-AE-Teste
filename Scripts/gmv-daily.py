from pyspark.sql import SparkSession
from pyspark.sql import functions as F, types as T
from pyspark.sql.window import Window
from datetime import date, timedelta, datetime
import argparse


spark = SparkSession.builder.getOrCreate()

# -------------------------
# Parametrização
# -------------------------

def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--snapshot-date", type=str, default=None)
    return p.parse_args()

args = parse_args()

if args.snapshot_date:
    snapshot_date = datetime.strptime(args.snapshot_date, "%Y-%m-%d").date()
else:
    snapshot_date = date.today() - timedelta(days=1)

snapshot_date_col = F.to_date(F.lit(snapshot_date))

PURCHASE_PATH = "s3://jonf-bucket/purchase/*.parquet"
PRODUCT_PATH = "s3://jonf-bucket/product_item/*.parquet"
PURCHASE_EXTRA_PATH = "s3://jonf-bucket/extra_info/*.parquet"

TARGET_TBL = "s3://jonf-bucket/gmv-daily/"

print("Snapshot date:", snapshot_date)

# -------------------------
# Função: último registro conhecido "as-of snapshot_date"
# -------------------------
def latest_as_of(df, key_cols, snapshot_date_key):
    """
    Seleciona o último registro por chave (key_cols),
    considerando apenas registros com transaction_date <= snapshot_date.
    """
    df_f = (
        df
        .filter(F.col("transaction_date") <= F.lit(snapshot_date_key))
        .withColumn(
            "_rn",
            F.row_number().over(
                Window.partitionBy(*key_cols).orderBy(F.col("transaction_datetime").desc())
            )
        )
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )
    return df_f

# -------------------------
# 1) Leitura
# -------------------------
purchase_raw = spark.read.format("parquet").load(PURCHASE_PATH)
product_item_raw = spark.read.format("parquet").load(PRODUCT_PATH)
purchase_extra_raw = spark.read.format("parquet").load(PURCHASE_EXTRA_PATH)

# -------------------------
# 2) # 2) EUltimo estado as-of snapshot_date
# -------------------------

# purchase: (purchase_id, purchase_partition) não considerado por não estar nos prints
purchase_key = ["purchase_id"]
purchase_asof = latest_as_of(purchase_raw, purchase_key, snapshot_date)

# product_item: (prod_item_id, prod_item_partition) não considerado por não estar nos prints
prod_item_key = ["purchase_id"]
product_item_asof = latest_as_of(product_item_raw, prod_item_key, snapshot_date)

# purchase_extra_info: (purchase_id, purchase_partition) não considerado por não estar nos prints
extra_key = ["purchase_id"]
purchase_extra_asof = latest_as_of(purchase_extra_raw, extra_key, snapshot_date)

# -------------------------
# 3) Join purchase, product_item, extra_info
# -------------------------
df_join = (
    purchase_asof.alias("p")
    .join(
        product_item_asof.alias("i"),
        on=F.col("p.purchase_id") == F.col("i.purchase_id"),
        how="left",
    )
    .join(
        purchase_extra_asof.alias("e"),
        on=F.col("p.purchase_id") == F.col("e.purchase_id"),
        how="left",
    )
)

# -------------------------
# 4) Enriquecimento
# -------------------------
enrich = (
    df_join
    .withColumn("snapshot_date", snapshot_date_col)
    .withColumn("gmv_date", F.to_date(F.col("p.release_date")))
    .withColumn("subsidiary", F.coalesce(F.col("e.subsidiary"), F.lit("missing")))
    #coluna purchase_total_value table purchase está no diagrama, mas como nao esta no print das tabelas nao considerei
    .withColumn("purchase_total_value", F.col("i.purchase_value") * F.col("i.item_quantity").cast("decimal(18,2)"))
)

# -------------------------
# 5) Regras de GMV
# - pagamento confirmado: release_date preenchida
# - não cancelada: status não pode ser CANCELADA / REEMBOLSADA
# -------------------------
gmv = (
    enrich
    .filter(F.col("gmv_date").isNotNull())
    #.filter(~F.col("p.purchase_status").isin(["CANCELADA", "REEMBOLSADA"])) não existe a coluna nos prints
)

# -------------------------
# 6) Agregação por dia e subsidiária
# -------------------------
gmv_agg = (
    gmv
    .groupBy("snapshot_date", "gmv_date", "subsidiary")
    .agg(
        F.sum("purchase_total_value").alias("gmv_value"),
        # rastrear inconsistência
        F.sum(F.when(F.col("subsidiary") == "missing", F.lit(1)).otherwise(F.lit(0))).alias("missing_subsidiary_qtd"),
        F.sum(F.when(F.col("purchase_total_value").isNull(), F.lit(1)).otherwise(F.lit(0))).alias("missing_value_qtd")
    )
    .withColumn("updated_at", F.current_timestamp())
)

# -------------------------
# 7) Escrita por partição snapshot_date
# -------------------------
(
    gmv_agg
    .write
    .format("delta")
    .mode("overwrite")
    .option("replaceWhere", f"snapshot_date = DATE('{snapshot_date}')")
    .save(TARGET_TBL)
)