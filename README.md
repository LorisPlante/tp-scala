# TP Spark Scala - Analyse de Fraude Bancaire

Ce projet est une analyse complète de données transactionnelles bancaires avec Apache Spark en Scala, visant à détecter des comportements frauduleux.

## 📁 Structure des données

- `users_data.csv` : Informations sur les clients (âge, crédit score, revenus, dettes)
- `cards_data.csv` : Données des cartes bancaires
- `transactions_data.csv` : Historique des transactions
- `mcc_codes.json` : Codes MCC (Merchant Category Codes)

---

## 📊 Analyse des Steps

### PARTIE 1 : Chargement des données

#### Step 1.1 - Chargement des fichiers CSV

**Objectif :** Charger les fichiers CSV avec inférence automatique du schéma.

**Technique utilisée :**

- `spark.read.option("header", "true").option("inferSchema", "true").csv()`

**Résultats :**

| Dataset      | Colonnes | Colonnes clés                                            |
| ------------ | -------- | -------------------------------------------------------- |
| Users        | 14       | id, current_age, credit_score, yearly_income, total_debt |
| Cards        | 13       | id, client_id, card_brand, card_type, credit_limit       |
| Transactions | 12       | id, date, card_id, amount, use_chip, mcc, errors         |

**Analyse :**
L'inférence de schéma a correctement détecté les types : `Integer` pour les IDs, `Double` pour les coordonnées GPS, `Timestamp` pour les dates. Cependant, les colonnes monétaires (`amount`, `yearly_income`, `total_debt`) sont restées en `String` à cause du symbole `$`, nécessitant un nettoyage ultérieur.

---

#### Step 1.2 - Chargement des fichiers JSON

**Objectif :** Charger les fichiers JSON (codes MCC).

**Technique utilisée :**

- `spark.read.option("multiline", "true").json()`

**Résultats :**

- **109 codes MCC** chargés
- Format original : colonnes = codes MCC, valeurs = descriptions
- Exemples : `5411` → "Grocery Stores, Supermarkets", `5813` → "Drinking Places"

**Analyse :**
Le format JSON utilise les codes MCC comme noms de colonnes (ex: `"5411": "Grocery Stores"`), ce qui nécessitera une transformation pivot pour les jointures.

---

### PARTIE 2 : Analyse de volumétrie

#### Steps 2-4 - Statistiques sur les montants

**Objectif :** Analyser la distribution des montants de transactions.

**Techniques utilisées :**

- Nettoyage des données : `regexp_replace(col("amount"), "\\$", "")` pour enlever le symbole $
- Statistiques descriptives : `mean`, `min`, `max`, `percentile_approx`
- Classification en tranches avec `when().otherwise()`

**Résultats - Distribution par tranches :**

| Tranche  | Nombre TX | Pourcentage | Montant moyen |
| -------- | --------- | ----------- | ------------- |
| 10–50 $  | 5 271 899 | 39.62%      | 26.83 $       |
| 50–200 $ | 4 139 987 | 31.11%      | 89.11 $       |
| < 10 $   | 3 574 928 | 26.87%      | -15.38 $      |
| > 200 $  | 319 101   | 2.40%       | 364.96 $      |

**Résultats - Statistiques globales :**

| Métrique | Valeur     |
| -------- | ---------- |
| Moyenne  | 42.98 $    |
| Médiane  | 28.99 $    |
| Minimum  | -500.00 $  |
| Maximum  | 6 820.20 $ |

**Analyse :**

- **70.73%** des transactions sont inférieures à 50 $ → comportement normal de consommation quotidienne
- Seulement **2.4%** dépassent 200 $ → ces transactions méritent une attention particulière
- Les montants négatifs (jusqu'à -500 $) représentent des **remboursements**
- L'écart entre moyenne (42.98 $) et médiane (28.99 $) indique une **distribution asymétrique** tirée vers le haut par les grosses transactions

---

#### Step 5 - Analyse temporelle

**Objectif :** Identifier les patterns temporels des transactions.

**Techniques utilisées :**

- Extraction de composantes : `hour()`, `dayofweek()`, `month()`, `date_format()`
- Agrégation par période temporelle
- Calcul d'écart à la moyenne pour détecter les heures d'activité anormale

**Résultats - Distribution par heure :**

| Période    | Heures  | Transactions | % du total |
| ---------- | ------- | ------------ | ---------- |
| 🌙 Nuit    | 0h-5h   | ~770 000     | ~5.8%      |
| 🌅 Matin   | 6h-9h   | ~3 417 000   | ~25.7%     |
| ☀️ Journée | 10h-16h | ~6 244 000   | ~46.9%     |
| 🌆 Soirée  | 17h-23h | ~2 875 000   | ~21.6%     |

**Top 5 heures les plus actives :**

| Heure | Transactions | % total |
| ----- | ------------ | ------- |
| 12h   | 953 498      | 7.17%   |
| 11h   | 943 671      | 7.09%   |
| 7h    | 901 756      | 6.78%   |
| 13h   | 900 703      | 6.77%   |
| 14h   | 887 776      | 6.67%   |

**Heures creuses (potentiellement suspectes) :**

| Heure | Transactions | % total |
| ----- | ------------ | ------- |
| 3h    | 103 784      | 0.78%   |
| 2h    | 112 481      | 0.85%   |
| 4h    | 114 985      | 0.86%   |
| 1h    | 115 586      | 0.87%   |

**Résultats - Distribution par jour :**

| Jour      | Transactions |
| --------- | ------------ |
| Thursday  | 1 918 666    |
| Saturday  | 1 902 370    |
| Sunday    | 1 899 044    |
| Monday    | 1 896 914    |
| Tuesday   | 1 897 678    |
| Wednesday | 1 895 871    |
| Friday    | 1 895 372    |

**Analyse :**

- **Pic d'activité entre 11h et 14h** (pause déjeuner = achats alimentaires)
- **Creux nocturne entre 1h et 4h** (<1% des transactions) → les transactions à ces heures sont potentiellement suspectes
- Distribution **quasi-uniforme** par jour de la semaine (~1.9M chacun) → pas de pattern hebdomadaire notable
- Le jeudi est légèrement plus actif (+1.2% vs moyenne)

---

### PARTIE 3 : Enrichissement métier

#### Step 6 - Jointure avec les codes MCC

**Objectif :** Enrichir les transactions avec les catégories de marchands.

**Technique utilisée :**

- Transformation du JSON (format colonnes → lignes) avec `stack()`
- Left join pour préserver toutes les transactions

**Résultats - Top 10 catégories par volume :**

| Catégorie                     | Transactions | % total |
| ----------------------------- | ------------ | ------- |
| Grocery Stores, Supermarkets  | 1 592 584    | 11.97%  |
| Miscellaneous Food Stores     | 1 460 875    | 10.98%  |
| Service Stations              | 1 424 711    | 10.71%  |
| Eating Places and Restaurants | 999 738      | 7.51%   |
| Drug Stores and Pharmacies    | 772 913      | 5.81%   |
| Tolls and Bridge Fees         | 674 135      | 5.07%   |
| Wholesale Clubs               | 601 942      | 4.52%   |
| Money Transfer                | 589 140      | 4.43%   |
| Taxicabs and Limousines       | 500 662      | 3.76%   |
| Fast Food Restaurants         | 499 659      | 3.75%   |

**Résultats - Catégories à montant élevé (risque potentiel) :**

| Catégorie      | Volume | Montant moyen | Montant max |
| -------------- | ------ | ------------- | ----------- |
| Cruise Lines   | 428    | 1 551.42 $    | 6 613.44 $  |
| Airlines       | 2 861  | 729.83 $      | 3 029.23 $  |
| Hospitals      | 3 468  | 726.08 $      | 2 449.40 $  |
| Legal Services | 7 095  | 535.69 $      | 2 244.36 $  |

**Analyse :**

- Les **3 premières catégories** (alimentation + essence) représentent **33.66%** du volume total → comportement de consommation classique
- **Money Transfer** (589K transactions) est une catégorie à surveiller car souvent utilisée pour le blanchiment
- Les catégories industrielles (Steelworks, Metal Fabrication) ont des montants moyens très élevés (~750$) mais un volume faible → transactions B2B légitimes
- **Cruise Lines** présente le montant moyen le plus élevé (1 551$) → à surveiller pour fraudes sur cartes volées

---

#### Step 7 - Analyse des erreurs

**Objectif :** Étudier les transactions avec erreurs et calculer les taux d'erreur.

**Résultats globaux :**

| Métrique                  | Valeur  |
| ------------------------- | ------- |
| Transactions avec erreurs | 211 393 |
| Taux d'erreur global      | 1.59%   |

**Types d'erreurs observés :**

- `Insufficient Balance` - Solde insuffisant
- `Bad PIN` - Code PIN incorrect
- `Bad Card Number` - Numéro de carte invalide
- `Bad Expiration` - Date d'expiration incorrecte
- `Technical Glitch` - Problème technique

**Résultats - Top cartes avec le plus d'erreurs :**

| Card ID | Total TX | TX avec erreurs | Taux erreur |
| ------- | -------- | --------------- | ----------- |
| 2220    | 6 726    | 1 006           | **14.96%**  |
| 2644    | 6 530    | 954             | **14.61%**  |
| 5586    | 6 600    | 951             | **14.41%**  |
| 4416    | 191      | 24              | 12.57%      |
| 5364    | 4 277    | 443             | 10.36%      |

**Analyse :**

- Le taux d'erreur global de **1.59%** est dans la norme bancaire
- Les cartes **2220, 2644, 5586** ont des taux d'erreur **~10x supérieurs** à la moyenne → comportement hautement suspect
- Ces cartes ont un volume élevé (>6 500 TX) avec un taux d'erreur >14% → probable utilisation frauduleuse
- Pattern typique de **"card testing"** : le fraudeur teste une carte volée avec de multiples petites transactions

---

#### Step 8 - Création d'indicateurs

**Objectif :** Construire des KPIs de risque par carte.

**Indicateurs créés :**

| Indicateur              | Description                     | Utilité               |
| ----------------------- | ------------------------------- | --------------------- |
| `nb_transactions_jour`  | Nombre de TX par carte par jour | Vélocité              |
| `montant_total_jour`    | Somme des montants par jour     | Volume financier      |
| `nb_villes_differentes` | Villes distinctes par carte     | Mobilité géographique |
| `ratio_erreur`          | % de transactions en erreur     | Fiabilité             |

**Résultats - Cartes les plus actives par jour :**

| Card ID | Date       | TX/jour | Montant total |
| ------- | ---------- | ------- | ------------- |
| 2408    | 2011-06-12 | **29**  | 911.06 $      |
| 2408    | 2015-11-06 | **28**  | 913.09 $      |
| 2408    | 2016-04-11 | **26**  | 854.06 $      |
| 4938    | 2015-04-19 | 24      | 588.59 $      |
| 3239    | 2018-08-29 | 23      | 901.07 $      |

**Analyse :**

- La carte **2408** apparaît plusieurs fois dans le top avec **26-29 transactions/jour** → comportement suspect
- Une personne normale fait en moyenne **2-5 transactions/jour**
- Les cartes avec >20 TX/jour sur plusieurs dates différentes sont des **signaux forts de fraude**
- Ces indicateurs combinés forment la base d'un score de risque

---

#### Step 9 - Détection de comportements suspects

> ⚠️ **Note :** L'exécution de ce step a été interrompue par un problème de mémoire RAM insuffisante. Les résultats ci-dessous sont théoriques, basés sur le code implémenté.

**Objectif :** Identifier les cartes potentiellement frauduleuses.

**Seuils de détection définis :**

```scala
val SEUIL_TX_PAR_JOUR = 10        // > 10 transactions/jour
val SEUIL_VILLES = 3              // > 3 villes différentes
val SEUIL_MONTANT_JOUR = 5000.0   // > 5000$/jour
val SEUIL_RATIO_ERREUR = 0.1      // > 10% d'erreurs
```

**Système de scoring (théorique) :**
Chaque critère dépassé ajoute 1 point au score de risque (0-4).

**Interprétation du score :**

| Score | Niveau   | Action recommandée      |
| ----- | -------- | ----------------------- |
| 1     | Faible   | Surveillance passive    |
| 2     | Modéré   | Alerte de second niveau |
| 3     | Élevé    | Vérification manuelle   |
| 4     | Critique | Blocage immédiat        |

**Analyse (basée sur les steps précédents) :**
Les cartes qui seraient identifiées comme suspectes cumulent plusieurs critères :

- **2408** : Vélocité extrême (>25 TX/jour) → flag_tx_elevees
- **2220, 2644, 5586** : Taux d'erreur >14% → flag_erreurs
- Combinaison de ces facteurs = probabilité de fraude élevée

---

#### Step 10 - Synthèse et Bonus

> ⚠️ **Note :** L'exécution de ce step a été interrompue par un problème de mémoire RAM insuffisante. Les éléments ci-dessous décrivent les fonctionnalités implémentées dans le code mais non exécutées.

**Objectif :** Consolider les résultats et enrichir l'analyse.

**Bonus implémentés (non exécutés) :**

##### Bonus 1 : Comparaison clients normaux vs suspects

Analyse des profils démographiques (âge, crédit score, revenus) pour identifier des différences significatives entre les clients ayant des cartes suspectes et les autres.

##### Bonus 2 : Export Parquet

```scala
suspiciousCards.write.mode("overwrite").parquet("output/suspicious_cards.parquet")
```

Format Parquet = compression + colonnes typées + lecture optimisée pour analyses ultérieures.

##### Bonus 3 : Score de risque pondéré

```scala
col("flag_tx_elevees") * 25 +      // 25 points
col("flag_multi_villes") * 30 +    // 30 points (critère le plus important)
col("flag_montant_eleve") * 25 +   // 25 points
col("flag_erreurs") * 20           // 20 points
```

**Classification finale (théorique) :**

| Score pondéré | Niveau   |
| ------------- | -------- |
| ≥ 75          | CRITIQUE |
| ≥ 50          | ÉLEVÉ    |
| ≥ 25          | MODÉRÉ   |
| < 25          | FAIBLE   |

**⚡ Problème rencontré :**
Le traitement de ~13.3 millions de transactions avec des jointures multiples et des agrégations complexes a dépassé la mémoire disponible (4 Go configurés). Solutions possibles :

- Augmenter `spark.driver.memory` et `spark.executor.memory`
- Utiliser un cluster Spark distribué
- Réduire le volume de données avec un échantillonnage

---

## 🎯 Conclusions

> ℹ️ Les steps 9 et 10 n'ont pas pu être exécutés entièrement à cause d'un problème de mémoire RAM. Les conclusions ci-dessous sont basées sur les résultats obtenus (steps 1-8).

### Patterns principaux observés

1. **Distribution asymétrique** des montants : 70% < 50$, seulement 2.4% > 200$
2. **Pics d'activité** entre 11h-14h (7% par heure) vs creux nocturne (0.78% à 3h)
3. **Top 3 catégories** (alimentaire + essence) = 33.66% du volume
4. **Taux d'erreur** de 1.59% globalement, mais certaines cartes atteignent 14-15%
5. **Cartes potentiellement suspectes identifiées** : 2408 (vélocité), 2220/2644/5586 (erreurs)

### Indicateurs utiles pour un modèle ML

- ✅ Vélocité (nb transactions/jour) - seuil proposé : >10 suspect, >25 critique
- ✅ Volume financier journalier - seuil proposé : >5000$ suspect
- ✅ Diversité géographique - seuil proposé : >3 villes suspect
- ✅ Ratio d'erreurs - seuil proposé : >10% suspect
- ✅ Catégorie MCC - Money Transfer et Cruise Lines à surveiller
- ✅ Heure de transaction - 1h-4h = période à risque

---

## ⚠️ Problèmes rencontrés

### Mémoire RAM insuffisante (Steps 9-10)

L'exécution s'est interrompue lors des étapes de détection de fraude et de synthèse à cause d'un **dépassement de mémoire**.

**Configuration utilisée :**

```scala
.config("spark.driver.memory", "4g")
.config("spark.executor.memory", "4g")
.config("spark.sql.shuffle.partitions", "50")
```

**Cause probable :**

- Volume de données élevé (~13.3M transactions)
- Jointures multiples entre DataFrames volumineux
- Agrégations avec `groupBy` sur de nombreuses colonnes

**Solutions recommandées :**

- Augmenter la RAM allouée (8-16 Go)
- Utiliser `.persist()` ou `.cache()` sur les DataFrames intermédiaires
- Exécuter sur un cluster Spark avec plusieurs nœuds
- Échantillonner les données pour le développement (`df.sample(0.1)`)

---

## 🚀 Pistes d'amélioration

1. Intégrer des labels de fraude pour entraîner un modèle supervisé
2. Implémenter Spark Streaming pour la détection en temps réel
3. Créer des profils de comportement par client
4. Ajouter des features temporelles avancées (jours fériés, saisonnalité)
5. Déployer un modèle ML (Random Forest, XGBoost, ou Deep Learning)
6. **Optimiser la gestion mémoire** pour exécuter les steps 9-10

---

## 📦 Technologies utilisées

- **Apache Spark 3.x** - Traitement distribué
- **Scala** - Langage de programmation
- **Parquet** - Format de stockage optimisé

---

## 📈 Volumétrie du dataset

| Dataset      | Volume         |
| ------------ | -------------- |
| Transactions | ~13.3 millions |
| Users        | ~2 000 clients |
| Cards        | ~6 000 cartes  |
| MCC Codes    | 109 catégories |
