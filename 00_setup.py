# Databricks notebook source
# MAGIC %md
# MAGIC # 🧰 00 · Préparation du labo du Professeur Chen
# MAGIC
# MAGIC Ce notebook prépare tout ce qu'il faut pour le TP. **Il suffit de cliquer sur *Run all*** (⏱️ environ 1 minute).
# MAGIC
# MAGIC Il va :
# MAGIC 1. créer votre schéma `pokemon_chen` et le volume `labo`
# MAGIC 2. télécharger les fichiers du TP dans ce volume
# MAGIC 3. vérifier que votre compte peut joindre l'API PokéAPI
# MAGIC
# MAGIC ⚠️ Si une cellule affiche ❌, lisez le message : il vous dit quoi faire.

# COMMAND ----------

# --- Paramètres (enseignant : adapter l'URL ci-dessous) ---
# Dépôt public contenant les fichiers du TP (URL "raw", sans slash final)
SOURCE_URL = "https://raw.githubusercontent.com/ju475/BigData_Databicks_Pokemon/main"

FICHIERS = [
    "suspects.csv",
    "inventaire_labo.csv",
    "agendas.json",
    "pokedex_backup.json",   # copie de secours de l'API
]

SCHEMA = "pokemon_chen"
VOLUME = "labo"

# Le catalogue par défaut de votre workspace (souvent "workspace" en Free Edition)
CATALOG = spark.sql("SELECT current_catalog()").first()[0]
BASE_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"

print(f"Catalogue détecté : {CATALOG}")
print(f"Volume cible      : {BASE_PATH}")

# COMMAND ----------

# 1️⃣ Création du schéma et du volume
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.{VOLUME}")
print(f"✅ Schéma {CATALOG}.{SCHEMA} et volume {VOLUME} prêts")

# COMMAND ----------

# 2️⃣ Téléchargement des fichiers du TP
import os, requests

echecs = []

for nom in FICHIERS:
    url = f"{SOURCE_URL}/{nom}"
    cible = f"{BASE_PATH}/{nom}"
    os.makedirs(os.path.dirname(cible), exist_ok=True)
    try:
        r = requests.get(url, timeout=30)
        r.raise_for_status()
        with open(cible, "wb") as f:
            f.write(r.content)
        print(f"✅ {nom}  ({len(r.content)/1024:.0f} Ko)")
    except Exception as e:
        echecs.append(nom)
        print(f"❌ {nom} : {type(e).__name__}")

if echecs:
    print("\n⚠️ Certains fichiers n'ont pas pu être téléchargés.")
    print("👉 Pas de panique : voir la procédure manuelle dans la cellule suivante.")
else:
    print("\n🎉 Tous les fichiers sont en place !")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 🛟 Procédure manuelle (uniquement si des ❌ sont apparus ci-dessus)
# MAGIC 1. Téléchargez les fichiers du TP sur votre ordinateur (lien donné par votre enseignant)
# MAGIC 2. Dans la barre de gauche, ouvrez **Catalog**
# MAGIC 3. Naviguez jusqu'à votre catalogue → `pokemon_chen` → **Volumes** → `labo`
# MAGIC 4. Cliquez sur **Upload to this volume** et déposez `suspects.csv`, `inventaire_labo.csv` et `agendas.json`
# MAGIC 5. Créez un dossier `backup` dans le volume et déposez-y `pokedex_backup.json`
# MAGIC 6. Relancez la cellule de vérification ci-dessous

# COMMAND ----------

# 3️⃣ Test de l'API PokéAPI
try:
    r = requests.get("https://pokeapi.co/api/v2/pokemon/25", timeout=10)
    r.raise_for_status()
    print(f"✅ PokéAPI accessible (Pikachu : {r.json()['name']})")
except Exception as e:
    print(f"⚠️ PokéAPI inaccessible ({type(e).__name__}).")
    print("👉 Ce n'est pas bloquant : le TP utilisera la copie de secours (plan B).")

# COMMAND ----------

# ✅ Vérification finale
attendus = [f"{BASE_PATH}/{n}" for n in FICHIERS]
manquants = [p for p in attendus if not os.path.exists(p)]

if not manquants:
    print("🥳 Tout est prêt ! Ouvrez le notebook du TP et lancez-vous.")
else:
    print("❌ Fichiers manquants :")
    for p in manquants:
        print("   -", p)
    print("\n👉 Suivez la procédure manuelle ci-dessus, puis relancez cette cellule.")

# COMMAND ----------

display(dbutils.fs.ls(BASE_PATH))

# COMMAND ----------

# MAGIC %md
# MAGIC Pour l'instant pas faisable
# MAGIC ### 📊 Dernière étape : le tableau de bord du Professeur Chen
# MAGIC 1. Dans le menu de gauche, ouvrez **Workspace**
# MAGIC 2. Cliquez sur **Create** (ou les trois points d'un dossier) → **Import**
# MAGIC 3. Déposez le fichier `chen_dashboard.lvdash.json` fourni par votre enseignant
# MAGIC
# MAGIC Il restera vide pour l'instant : il se remplira au fur et à mesure que vous débloquerez vos badges. 🏅
