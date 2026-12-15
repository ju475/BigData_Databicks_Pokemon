# Databricks notebook source
# MAGIC %md
# MAGIC # 🚨 SOS du Professeur Chen : le Pokédex a été cambriolé !
# MAGIC
# MAGIC > *"Allô ? C'est Chen. Yo, c'est la merde : on m'a volé des Pokémon pendant la nuit ! Le labo est en pagaille, mes données sont partout et personne ne sait qui a fait le coup. J'ai besoin de data engineers. Vous êtes mes seuls espoirs !"*
# MAGIC
# MAGIC ## 🎯 Votre mission
# MAGIC Construire un **pipeline de données** en architecture **médaillon** pour retrouver le coupable.
# MAGIC
# MAGIC | Badge | Couche | Rôle | Statut |
# MAGIC |---|---|---|---|
# MAGIC | 🥉 Badge Bronze | **Bronze** | On récupère les données *brutes*, telles quelles | ⬜ |
# MAGIC | 🥈 Badge Argent | **Silver** | On nettoie, on type, on structure | ⬜ |
# MAGIC | 🥇 Badge Or | **Gold** | On croise les données pour résoudre l'enquête | ⬜ |
# MAGIC
# MAGIC ## ⏱️ Déroulé (2h45)
# MAGIC 1. Prise en main + concept médaillon (15 min)
# MAGIC 2. 🥉 Bronze (35 min)
# MAGIC 3. 🥈 Silver (50 min)
# MAGIC 4. 🥇 Gold : l'enquête (40 min)
# MAGIC 5. 🏁 Pipeline, time travel, lineage (25 min)
# MAGIC
# MAGIC 💡 **Règle du jeu** : les cellules marquées `✏️ À COMPLÉTER` sont à vous. Après chaque étape, lancez la cellule de validation pour débloquer votre badge.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🧭 Partie 0 : Prise en main
# MAGIC
# MAGIC ### L'architecture médaillon en 30 secondes
# MAGIC Comme dans le jeu, on passe les arènes dans l'ordre :
# MAGIC
# MAGIC ```
# MAGIC   Sources  ──►  🥉 BRONZE  ──►  🥈 SILVER  ──►  🥇 GOLD  ──►  Analyses / Dashboards
# MAGIC   (API,        données        données         données
# MAGIC    CSV,        brutes,        nettoyées,      prêtes à
# MAGIC    JSON)       inchangées     typées          répondre aux questions
# MAGIC ```
# MAGIC
# MAGIC - **Bronze** : on garde tout, y compris le sale. Si on se trompe plus tard, on peut toujours repartir de là.
# MAGIC - **Silver** : on corrige, dédoublonne, normalise.
# MAGIC - **Gold** : on agrège et on joint pour répondre à des questions métier.
# MAGIC
# MAGIC ### Les briques Databricks que vous allez utiliser
# MAGIC - **Notebook** : ce que vous lisez (Python, SQL et Markdown dans le même document)
# MAGIC - **Compute** : le cluster Spark qui exécute votre code
# MAGIC - **Delta Lake** : le format de stockage des tables (fiable, versionné)
# MAGIC - **Unity Catalog** : l'organisation des données (catalogue → schéma → table / volume)

# COMMAND ----------

# MAGIC %md
# MAGIC ### ⚙️ Configuration
# MAGIC Exécutez cette cellule **sans la modifier** (sauf indication de votre enseignant).

# COMMAND ----------

# --- Paramètres du TP (à adapter selon votre workspace) ---
CATALOG = "workspace"          # catalogue Unity Catalog
SCHEMA  = "pokemon_chen"       # schéma du TP
VOLUME  = "labo"               # volume contenant les fichiers sources

# Chemin du volume où se trouvent les fichiers fournis par l'enseignant
BASE_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"

# Fenêtre de temps du cambriolage (donnée par la police)
VOL_DEBUT = "2026-03-12 22:00:00"
VOL_FIN   = "2026-03-13 02:00:00"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"USE {CATALOG}.{SCHEMA}")

print(f"✅ Schéma actif : {CATALOG}.{SCHEMA}")
print(f"📁 Fichiers sources : {BASE_PATH}")

# COMMAND ----------

# Petit utilitaire de validation (ne pas modifier)
def valider(condition: bool, ok: str, ko: str):
    if condition:
        print(f"✅ {ok}")
    else:
        print(f"❌ {ko}")

# Contenu du volume : vous devriez voir les fichiers fournis
display(dbutils.fs.ls(BASE_PATH))

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # 🥉 Arène 1 : BRONZE
# MAGIC *"Récupérez TOUTES les données, sans rien changer. Même les sales."*
# MAGIC
# MAGIC Trois sources à ingérer :
# MAGIC | # | Source | Format | Méthode |
# MAGIC |---|---|---|---|
# MAGIC | 1 | Le Pokédex | API REST (PokéAPI) → JSON | `requests` + Spark |
# MAGIC | 2 | Le carnet de suspects + inventaire du labo | CSV | `spark.read.csv` |
# MAGIC | 3 | Les agendas des suspects | JSON | `spark.read.json` |

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1️⃣ Le Pokédex (PokéAPI)
# MAGIC L'API renvoie **un Pokémon par appel** : `https://pokeapi.co/api/v2/pokemon/{id}`.
# MAGIC
# MAGIC On récupère les **151 premiers** Pokémon, et on stocke la réponse brute dans le volume.

# COMMAND ----------

import json, time, requests

NB_POKEMON = 151
RAW_POKEDEX_PATH = f"{BASE_PATH}/raw/pokedex"
dbutils.fs.mkdirs(RAW_POKEDEX_PATH)

# Test sur un seul Pokémon pour observer la structure de la réponse
reponse = requests.get("https://pokeapi.co/api/v2/pokemon/25", timeout=10)
print(reponse.status_code)
print(list(reponse.json().keys()))

# COMMAND ----------

# MAGIC %md
# MAGIC 🔎 **Question** : parmi les clés affichées, lesquelles contiennent des *listes* ou des objets imbriqués ? Gardez-le en tête pour la Silver.

# COMMAND ----------

# ✏️ À COMPLÉTER : boucle d'appel à l'API
# Consignes :
#   - pour id de 1 à NB_POKEMON, appeler l'API
#   - ne garder la réponse que si le code HTTP est 200
#   - ajouter la réponse JSON (reponse.json()) à la liste `pokemons`
#   - faire une petite pause (time.sleep(0.1)) pour ne pas surcharger l'API

pokemons = []

for pokemon_id in range(1, NB_POKEMON + 1):
    # TODO : appeler l'API, vérifier le statut, ajouter à la liste
    pass

print(f"{len(pokemons)} Pokémon récupérés")

# COMMAND ----------

# 🛟 PLAN B : si l'API ne répond pas (réseau, quota), exécutez cette cellule
# à la place de la précédente : elle charge une copie de secours fournie.
#
# pokemons = json.load(open(f"{BASE_PATH}/backup/pokedex_backup.json"))

# COMMAND ----------

# On écrit les réponses brutes en JSON Lines dans le volume (1 objet par ligne)
contenu = "\n".join(json.dumps(p) for p in pokemons)
dbutils.fs.put(f"{RAW_POKEDEX_PATH}/pokedex.jsonl", contenu, overwrite=True)

# ✏️ À COMPLÉTER : lire ce fichier avec Spark, puis l'écrire en table Delta `bronze_pokedex`
# Indice : spark.read.json(chemin)  puis  .write.mode("overwrite").saveAsTable("bronze_pokedex")

# df_bronze_pokedex = ...
# ...

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2️⃣ Le carnet de suspects et l'inventaire du labo (CSV)
# MAGIC La police a fourni deux fichiers : `suspects.csv` et `inventaire_labo.csv` (les Pokémon présents lors du scan de ce matin).
# MAGIC
# MAGIC ⚠️ **En Bronze, on ne corrige rien.** On lit les colonnes en texte pour ne rien perdre.

# COMMAND ----------

# ✏️ À COMPLÉTER : lire suspects.csv et l'écrire en table `bronze_suspects`
# Indices :
#   spark.read.option("header", True).csv(chemin)
#   Ne pas activer inferSchema : on veut tout en string (bronze = brut)

# df_suspects = ...
# df_suspects.write.mode("overwrite").saveAsTable("bronze_suspects")

# ✏️ À COMPLÉTER : faire pareil pour inventaire_labo.csv → table `bronze_inventaire`

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3️⃣ Les agendas (JSON)
# MAGIC Les agendas de chaque suspect pour la nuit du 12 au 13 mars.

# COMMAND ----------

# ✏️ À COMPLÉTER : lire agendas.json et l'écrire en table `bronze_agendas`
# Attention : si le fichier est un tableau JSON multi-lignes, ajoutez .option("multiLine", True)

# df_agendas = ...
# df_agendas.write.mode("overwrite").saveAsTable("bronze_agendas")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 🏅 Validation du badge Bronze

# COMMAND ----------

def tables_existantes():
    return {t.name for t in spark.catalog.listTables()}

tables = tables_existantes()
attendues = {"bronze_pokedex", "bronze_suspects", "bronze_inventaire", "bronze_agendas"}

for t in sorted(attendues):
    valider(t in tables, f"Table {t} trouvée", f"Table {t} manquante")

if attendues.issubset(tables):
    valider(spark.table("bronze_pokedex").count() == NB_POKEMON,
            f"Le Pokédex contient bien {NB_POKEMON} Pokémon",
            "Le nombre de Pokémon ne correspond pas")
    print("\n🥉 BADGE BRONZE DÉBLOQUÉ ! Chen : « Pas mal, les données sont enfin à l'abri ! »")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🔍 Pause découverte : le Lakehouse
# MAGIC Vous avez créé vos tables en **Python**. Observez : on peut les interroger en **SQL** dans la même notebook, sur exactement les mêmes données.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM bronze_suspects LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC 🔎 **Observez les données** : listez au moins **3 problèmes** que vous voyez dans `bronze_suspects` et `bronze_agendas` (noms écrits différemment, dates, valeurs étranges…).
# MAGIC
# MAGIC *Vos notes :*
# MAGIC 1.
# MAGIC 2.
# MAGIC 3.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # 🥈 Arène 2 : SILVER
# MAGIC *"Nettoyez-moi tout ça ! Sans données propres, on va arrêter un innocent."*
# MAGIC
# MAGIC Objectif : produire 4 tables propres : `silver_pokedex`, `silver_suspects`, `silver_inventaire`, `silver_agendas`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1️⃣ Pokédex : aplatir le JSON imbriqué
# MAGIC Regardez le schéma de `bronze_pokedex` : `types`, `abilities` et `stats` sont des **tableaux de structs**.

# COMMAND ----------

spark.table("bronze_pokedex").printSchema()

# COMMAND ----------

from pyspark.sql import functions as F

# ✏️ À COMPLÉTER : construire un DataFrame `df_pokedex` avec UNE ligne par Pokémon et les colonnes :
#   id (int), nom (string, minuscules), taille_m (double), poids_kg (double), type_1, type_2, hp, attaque, defense, vitesse
#
# Indices :
#   - types : tableau [{slot, type:{name}}] → type_1 = types[0].type.name, type_2 = types[1].type.name (peut être null)
#   - stats : tableau [{base_stat, stat:{name}}] → utiliser F.expr("filter(stats, s -> s.stat.name = 'hp')[0].base_stat")
#   - ⚠️ PIÈGE : dans PokéAPI, `height` est en décimètres et `weight` en hectogrammes !
#     Il faut diviser par 10 pour obtenir mètres et kilogrammes.

bronze = spark.table("bronze_pokedex")

# df_pokedex = bronze.select(
#     F.col("id").cast("int").alias("id"),
#     ...
# )

# COMMAND ----------

# ✏️ À COMPLÉTER : écrire df_pokedex dans la table Delta `silver_pokedex`

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2️⃣ Suspects : normaliser les noms et les valeurs manquantes
# MAGIC Problèmes typiques à traiter :
# MAGIC - noms avec **espaces parasites** et **casse** incohérente (`"  giovanni R."`, `"GIOVANNI"`)
# MAGIC - valeurs manquantes déguisées : `"N/A"`, `"-"`, `"inconnu"`, `""` → à convertir en `null`
# MAGIC - **doublons** (même personne saisie deux fois avec de légères variations)
# MAGIC
# MAGIC 💡 Pour pouvoir faire des jointures fiables entre tables, on va créer une **clé normalisée** : `cle_nom`.
# MAGIC
# MAGIC ⚠️ Dans les agendas, certains noms sont écrits dans l'ordre **Nom Prénom** ! Une bonne clé ne doit donc pas dépendre de l'ordre des mots :
# MAGIC *minuscules → on garde uniquement les lettres → on découpe en mots → on **trie** les mots → on les recolle.*

# COMMAND ----------

# ✏️ À COMPLÉTER : nettoyer bronze_suspects
# Étapes suggérées :
#   1. F.trim + F.lower sur le nom
#   2. Retirer la ponctuation avec F.regexp_replace(col, r"[^a-z ]", "")
#   3. Remplacer les valeurs bidons par null : F.when(F.col(c).isin("N/A","-","inconnu",""), None).otherwise(F.col(c))
#   4. Créer la colonne `cle_nom` : F.array_join(F.array_sort(F.split(nom_nettoye, r"\s+")), " ")
#      (la colonne à nettoyer est `nom_complet` ; pensez aussi à `badge_acces` et `type_favori`)
#   5. Supprimer les doublons : .dropDuplicates(["cle_nom"])

# df_suspects_clean = ...
# df_suspects_clean.write.mode("overwrite").saveAsTable("silver_suspects")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3️⃣ Inventaire du labo
# MAGIC Simple : typer `pokemon_id` en entier et supprimer les doublons de scan.

# COMMAND ----------

# ✏️ À COMPLÉTER : créer `silver_inventaire`

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4️⃣ Agendas : le plus sale !
# MAGIC Les dates arrivent dans **plusieurs formats** (`2026-03-12 23:15`, `12/03/2026 23h15`, …) et les noms des suspects ne sont pas écrits comme dans le carnet.
# MAGIC
# MAGIC 💡 Indices :
# MAGIC - **3 formats de dates** circulent : `2026-03-12 21:30`, `12/03/2026 21h30` et `12-03-2026 21:30`
# MAGIC - `F.coalesce(F.to_timestamp(c, "yyyy-MM-dd HH:mm"), F.to_timestamp(c, "dd/MM/yyyy HH'h'mm"), ...)` teste plusieurs formats à la suite
# MAGIC - Le champ `lieu` est aussi sale (casse, espaces) : normalisez-le (`trim` + `lower`), vous en aurez besoin pour détecter « Labo Chen »
# MAGIC - Il y a des **doublons exacts** et une date « N/A » : à vous de décider quoi en faire
# MAGIC - Utilisez **la même logique de normalisation de nom** que pour les suspects, sinon la jointure échouera.
# MAGIC - Une date qui reste `null` après conversion = un format que vous n'avez pas encore traité !

# COMMAND ----------

# ✏️ À COMPLÉTER : nettoyer bronze_agendas
#   - créer `cle_nom` (même logique que pour les suspects)
#   - convertir la colonne date/heure en vrai timestamp (plusieurs formats)
#   - écrire le résultat dans `silver_agendas`

# COMMAND ----------

# MAGIC %md
# MAGIC ### 🏅 Validation du badge Argent

# COMMAND ----------

tables = tables_existantes()

for t in ["silver_pokedex", "silver_suspects", "silver_inventaire", "silver_agendas"]:
    valider(t in tables, f"Table {t} trouvée", f"Table {t} manquante")

ok_silver = all(t in tables for t in ["silver_pokedex", "silver_suspects", "silver_inventaire", "silver_agendas"])

if ok_silver:
    ag = spark.table("silver_agendas")
    valider(dict(ag.dtypes).get("date_heure", "") == "timestamp" or any(t == "timestamp" for _, t in ag.dtypes),
            "Les agendas ont une colonne de type timestamp",
            "Aucune colonne timestamp dans silver_agendas")
    valider(spark.table("silver_pokedex").filter("poids_kg > 1000").count() == 0,
            "Les poids sont cohérents (conversion hectogrammes → kg faite)",
            "Des poids sont aberrants : avez-vous divisé par 10 ?")
    valider(spark.table("silver_suspects").count() == spark.table("silver_suspects").select("cle_nom").distinct().count(),
            "Pas de doublons dans les suspects",
            "Il reste des doublons dans les suspects")
    print("\n🥈 BADGE ARGENT DÉBLOQUÉ ! Chen : « Enfin des données qui ont du sens ! »")

# COMMAND ----------

# MAGIC %md
# MAGIC ## ⏪ Bonus Delta Lake : le time travel
# MAGIC Un stagiaire maladroit a lancé une suppression sur la table des suspects… Voyons comment s'en sortir.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 💥 Oups : suppression accidentelle
# MAGIC DELETE FROM silver_suspects;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS nb_suspects FROM silver_suspects;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 🔎 L'historique de la table : chaque opération est versionnée
# MAGIC DESCRIBE HISTORY silver_suspects;

# COMMAND ----------

# ✏️ À COMPLÉTER : restaurer la table à la version précédant le DELETE
# Indice : RESTORE TABLE silver_suspects TO VERSION AS OF <numéro de version>
# (le numéro se trouve dans DESCRIBE HISTORY, juste avant l'opération DELETE)

# spark.sql("RESTORE TABLE silver_suspects TO VERSION AS OF ...")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # 🥇 Arène 3 : GOLD, l'enquête
# MAGIC *"Maintenant, résolvez l'affaire ! Croisez les tables, éliminez les innocents."*
# MAGIC
# MAGIC Chaque question vous donne un **indice** pour la suivante. Vous pouvez répondre en **SQL** ou en **PySpark**, comme vous préférez.
# MAGIC
# MAGIC Vous allez créer des tables Gold prêtes à l'emploi : `gold_pokemons_voles`, `gold_suspects_acces`, `gold_sans_alibi`, `gold_mobile`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🕵️ Question 1 : quels Pokémon ont disparu ?
# MAGIC Le Professeur possédait les **151 Pokémon** de la première génération. L'inventaire de ce matin ne contient que ceux qui sont encore là.
# MAGIC
# MAGIC 👉 Quels Pokémon du Pokédex (id ≤ 151) **ne sont pas** dans l'inventaire ?
# MAGIC
# MAGIC 💡 Notion à utiliser : **anti-join** (`LEFT ANTI JOIN`).

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ✏️ À COMPLÉTER
# MAGIC -- CREATE OR REPLACE TABLE gold_pokemons_voles AS
# MAGIC -- SELECT p.id, p.nom, p.type_1, p.type_2
# MAGIC -- FROM silver_pokedex p
# MAGIC -- LEFT ANTI JOIN silver_inventaire i ON ...
# MAGIC
# MAGIC SELECT 'À compléter' AS statut;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM gold_pokemons_voles ORDER BY id;

# COMMAND ----------

# MAGIC %md
# MAGIC 🔎 **Indice débloqué** : regardez les *types* des Pokémon volés. Notez-les, ils serviront à la question 4.
# MAGIC
# MAGIC *Vos notes :*

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🕵️ Question 2 : qui avait accès au labo ?
# MAGIC Seuls les suspects ayant un **badge d'accès valide** ont pu entrer. Filtrez `silver_suspects` en fonction de la colonne `badge_acces` nettoyée (« oui »).
# MAGIC
# MAGIC 💡 Pensez à gérer les valeurs `null` : un badge inconnu, est-ce un accès refusé ou une donnée manquante ?

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ✏️ À COMPLÉTER : créer gold_suspects_acces
# MAGIC SELECT 'À compléter' AS statut;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🕵️ Question 3 : qui n'a pas d'alibi ?
# MAGIC Un suspect a un alibi s'il est enregistré **ailleurs que dans le labo** pendant le créneau du vol (`VOL_DEBUT` → `VOL_FIN`).
# MAGIC
# MAGIC 💡 Étapes :
# MAGIC 1. Dans `silver_agendas`, trouver les lignes **dans la fenêtre** de temps du vol (`BETWEEN`). Attention : comparez des **timestamps complets**, pas seulement des heures !
# MAGIC 2. Garder ceux dont le lieu n'est pas le labo : ce sont les suspects **avec alibi**
# MAGIC 3. Les suspects ayant accès **moins** ceux avec alibi = suspects **sans alibi** (encore un anti-join !)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ✏️ À COMPLÉTER : créer gold_sans_alibi
# MAGIC SELECT 'À compléter' AS statut;

# COMMAND ----------

# MAGIC %md
# MAGIC ⚠️ **Fausse piste ?** Si l'un des suspects semble sans alibi, vérifiez que ce n'est pas dû à un **mauvais nettoyage** (nom mal normalisé, date mal convertie). Un innocent ne doit pas payer pour une jointure ratée !

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🕵️ Question 4 : qui avait un mobile ?
# MAGIC Un dresseur passionné par un certain **type** de Pokémon a de bonnes raisons de les voler.
# MAGIC
# MAGIC 👉 Croisez les suspects sans alibi avec les types des Pokémon volés (colonne `type_favori` du carnet).
# MAGIC
# MAGIC 💡 Pensez aux deux colonnes de type (`type_1`, `type_2`).

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ✏️ À COMPLÉTER : créer gold_mobile
# MAGIC SELECT 'À compléter' AS statut;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🎯 Question finale : qui est le coupable ?
# MAGIC Une seule requête doit retourner **un seul nom**.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ✏️ À COMPLÉTER : requête finale
# MAGIC SELECT 'À compléter' AS coupable;

# COMMAND ----------

import hashlib

# Validation du coupable : on saisit le PRÉNOM du coupable (en minuscules)
HASH_COUPABLE = "ed12b397a6fc1d1e985815475d640e6e905cbdc1c4332821a7b266acb0712d7a"

def verifier_coupable(prenom: str):
    h = hashlib.sha256(("chen2026:" + prenom.strip().lower()).encode()).hexdigest()
    if h == HASH_COUPABLE:
        print("🥇 BADGE OR DÉBLOQUÉ ! Chen : « C'était donc lui ?! Merci, vous êtes les meilleurs ! »")
    else:
        print("❌ Ce n'est pas le bon coupable... Vérifiez vos jointures et votre nettoyage.")

# ✏️ À COMPLÉTER : verifier_coupable("prenom_du_coupable")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # 🏁 Épilogue : industrialiser le pipeline
# MAGIC Vous avez tout fait à la main, cellule par cellule. Mais Chen a un autre problème : **de nouveaux vols auront lieu**, et il faudra relancer l'enquête chaque jour.
# MAGIC
# MAGIC ## 🔗 1. Le lineage (Unity Catalog)
# MAGIC 1. Dans le panneau de gauche, ouvrez **Catalog**
# MAGIC 2. Cliquez sur la table `gold_pokemons_voles`
# MAGIC 3. Onglet **Lineage** → *See lineage graph*
# MAGIC
# MAGIC 🔎 **Question** : Databricks a retrouvé seul le chemin Bronze → Silver → Gold. Quel intérêt pour un data engineer si une donnée est fausse ?

# COMMAND ----------

# MAGIC %md
# MAGIC ## ⚙️ 2. Automatiser avec un Job / Pipeline
# MAGIC Transformons ce notebook en **workflow** :
# MAGIC
# MAGIC 1. Menu **Jobs & Pipelines** → *Create* → *Job*
# MAGIC 2. Ajoutez **3 tâches** (une par couche) qui exécutent les notebooks Bronze, Silver et Gold
# MAGIC 3. Définissez les **dépendances** : Bronze → Silver → Gold
# MAGIC 4. Planifiez le job (par exemple tous les jours à 8h)
# MAGIC 5. Lancez-le manuellement et observez l'exécution
# MAGIC
# MAGIC 💡 **Pour aller plus loin** : la même chose peut être déclarée avec **Lakeflow Spark Declarative Pipelines** (ex Delta Live Tables), où l'on décrit *ce que l'on veut* et Databricks gère l'orchestration, la qualité des données (`EXPECT`) et le monitoring. Votre enseignant vous en fera une démo.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 📊 3. (Bonus) Le tableau de bord du Professeur Chen
# MAGIC Lancez un `display()` sur une table Gold puis cliquez sur **+ → Visualisation**, ou créez un **Dashboard** à partir d'une requête.
# MAGIC
# MAGIC Quelques idées :
# MAGIC - Répartition des Pokémon volés par type
# MAGIC - Timeline des déplacements des suspects pendant la nuit du vol

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🎓 Bilan : ce que vous avez appris
# MAGIC | Concept | Où ? |
# MAGIC |---|---|
# MAGIC | Architecture médaillon | Bronze → Silver → Gold |
# MAGIC | Ingestion multi-sources | API, CSV, JSON |
# MAGIC | Nettoyage de données | Normalisation, types, doublons, formats de dates |
# MAGIC | Delta Lake | Tables fiables, `DESCRIBE HISTORY`, `RESTORE` |
# MAGIC | Lakehouse | Même donnée en Python **et** en SQL |
# MAGIC | Unity Catalog | Organisation, lineage |
# MAGIC | Orchestration | Jobs / Pipelines |
# MAGIC
# MAGIC ### 💬 Pour la discussion
# MAGIC - Qu'aurait-on pu faire si on avait perdu le Bronze ?
# MAGIC - Pourquoi ne pas nettoyer directement à l'ingestion ?
# MAGIC - Quels contrôles qualité ajouteriez-vous pour que le pipeline soit fiable en production ?
