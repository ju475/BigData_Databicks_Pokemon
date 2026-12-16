# TP Databricks : l'affaire du Professeur Chen

Durée : **2h45** · Niveau : débutant · Thème : pipeline de données en architecture médaillon

## À faire avant la séance (10 minutes)

1. Créez un compte **Databricks Free Edition** : https://www.databricks.com/learn/free-edition
   - Inscription avec email (code de vérification) ou Google/Microsoft
   - Choisissez bien **Free Edition** (et non l'essai gratuit de 14 jours)
2. Connectez-vous une première fois et vérifiez que vous arrivez sur votre workspace.
3. Lien vers le dépôt du TP : https://github.com/ju475/BigData_Databicks_Pokemon

> 💡 Faites-le à l'avance : la création de compte peut prendre du temps.

## Le jour du TP (5 minutes)

1. **Importer les notebooks**
   - Menu **Workspace** → **Create** (ou ⋮ d'un dossier) → **Import**
   - Importez `00_setup.py` et `TP_Databricks_Pokemon_Medaillon.py`
2. **Lancer le setup**
   - Ouvrez `00_setup`, cliquez sur **Run all**
   - Vous devez voir « 🥳 Tout est prêt ! » (en cas de ❌, suivez le message affiché)
3. **Importer le dashboard** (même procédure que l'étape 1) : `chen_dashboard.lvdash.json`
4. **Ouvrir le TP** et suivez le fil de l'histoire

## Problèmes fréquents

| Symptôme | Solution |
|---|---|
| Le notebook ne s'exécute pas | Vérifiez en haut à droite que le compute est bien en **Serverless** |
| ❌ au téléchargement dans `00_setup` | Uploadez les fichiers à la main dans le volume (procédure dans le notebook) |
| L'API PokéAPI ne répond pas | Normal parfois : utilisez la cellule « Plan B » du TP |
| « Table not found » | Relancez les cellules de la couche précédente |
| Vous êtes bloqué(e) | Levez la main, ou lisez l'indice sous la question |

## Au programme

🥉 **Bronze** : ingérer les données brutes (API, CSV, JSON)
🥈 **Silver** : nettoyer et structurer
🥇 **Gold** : croiser les données pour trouver le coupable
🏁 **Épilogue** : automatiser avec un Job, lineage, time travel

Bonne enquête ! 🕵️
