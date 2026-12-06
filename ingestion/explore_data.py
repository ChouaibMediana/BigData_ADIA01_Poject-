
import pandas as pd
from pathlib import Path

# Chemin du dataset
PROJECT_ROOT = Path(__file__).resolve().parents[1]
DATA_PATH = PROJECT_ROOT / "data" / "paysim.csv"

# Chargement
df = pd.read_csv(DATA_PATH)

# 1. Dimensions
print("Dimensions :", df.shape)

# 2. Colonnes
print("\nColonnes :")
print(df.columns.tolist())

# 3. Types
print("\nTypes des colonnes :")
print(df.dtypes)

# 4. Valeurs manquantes
print("\nValeurs manquantes :")
print(df.isnull().sum())

# 5. Doublons
print("\nNombre de doublons :", df.duplicated().sum())

# 6. Répartition des fraudes
print("\nRépartition des fraudes :")
print(df["isFraud"].value_counts())

print("\nPourcentage des fraudes :")
print(df["isFraud"].value_counts(normalize=True) * 100)

# 7. Types de transactions
print("\nTypes de transactions :")
print(df["type"].value_counts())
