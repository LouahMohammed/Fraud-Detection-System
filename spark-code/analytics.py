from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# Initialisation de la session
spark = SparkSession.builder \
    .appName("Fraud Analytics") \
    .master("local[*]") \
    .getOrCreate()

# Pour éviter les logs inutiles (comme discuté tout à l'heure)
spark.sparkContext.setLogLevel("ERROR")

# 1. Lecture des données Parquet sur HDFS
print("\n📂 Chargement des données depuis HDFS...")
try:
    df = spark.read.parquet("hdfs://hadoop-master:9000/fraud/data")
    df.createOrReplaceTempView("transactions")

    print("\n" + "="*30)
    print("📈 KPIs GLOBAUX")
    print("="*30)
    spark.sql("""
        SELECT 
            COUNT(*) as total_trans,
            ROUND(SUM(amount), 2) as total_argent,
            ROUND(AVG(amount), 2) as montant_moyen,
            SUM(CASE WHEN is_fraud THEN 1 ELSE 0 END) as nb_fraudes
        FROM transactions
    """).show()

    print("\n" + "="*30)
    print("🌍 TOP PAYS PAR FRAUDE")
    print("="*30)
    spark.sql("""
        SELECT country, 
               COUNT(*) as total,
               SUM(CASE WHEN is_fraud THEN 1 ELSE 0 END) as fraudes
        FROM transactions
        GROUP BY country
        ORDER BY fraudes DESC
        LIMIT 10
    """).show()

    print("\n" + "="*30)
    print("🎯 PERFORMANCE DU SCORING")
    print("="*30)
    spark.sql("""
        SELECT alert_level, 
               COUNT(*) as total,
               ROUND(AVG(fraud_score), 2) as score_moyen
        FROM transactions
        GROUP BY alert_level
        ORDER BY score_moyen DESC
    """).show()

except Exception as e:
    print(f"❌ Erreur lors de la lecture des données : {e}")
    print("Assurez-vous que le script de streaming a bien généré des fichiers dans HDFS.")

finally:
    spark.stop()
