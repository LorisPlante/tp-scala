import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

object TPSpark {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
     .appName("Analyse Fraude")
     .master("local[*]")
     .config("spark.driver.memory", "4g")           // Plus de RAM pour le driver
     .config("spark.executor.memory", "4g")         // Plus de RAM pour les executors
     .config("spark.sql.shuffle.partitions", "50")  // Réduire les partitions
     .config("spark.memory.fraction", "0.8")        // Plus de mémoire pour le stockage
     .getOrCreate()

     import spark.implicits._

    println("=" * 80)
    println("PARTIE 1: Chargement des données")
    println("=" * 80)

    println("Step 1.1 : Chargement des fichiers CSV avec schéma inféré...")
    
    val usersDF = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv("archive/users_data.csv")
    
    val cardsDF = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv("archive/cards_data.csv")
    
    val transactionsDF = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv("archive/transactions_data.csv")
    
    println("✓ SUCCESS: Fichiers CSV chargés ✅")

    println("ÉTAPE 1.2: Chargement des fichiers JSON...")
    
    val mccCodesDF = spark.read
      .option("multiline", "true")
      .json("archive/mcc_codes.json")

    // val fraudLabelsDF = spark.read
    //   .option("multiline", "true")
    //   .json("archive/train_fraud_labels.json")

    println("✓ SUCCESS: Fichiers JSON chargés ✅")

    // USER
    println("Display users datas 👥")
    usersDF.printSchema()
    usersDF.show(10, truncate = false)

    // CARDS
    println("Display cards datas 💳")
    cardsDF.printSchema()
    cardsDF.show(10, truncate = false)

    // TRANSACTION
    println("Display transaction datas 💶")
    transactionsDF.printSchema()
    transactionsDF.show(10, truncate = false)

    // MCCCODE
    println(s"Nombre de colonnes: ${mccCodesDF.columns.length}")
    mccCodesDF.printSchema()
    mccCodesDF.show(10, truncate = false)

    // FRAUD LABEL
    // println("Display fraud datas 🚔")
    // fraudLabelsDF.printSchema()
    // fraudLabelsDF.show(10, truncate = false)

    println("=" * 80)
    println("PARTIE 2: Analyse de volumétrie")
    println("=" * 80)

    val transactionsCleaned = transactionsDF.withColumn(
      "amount_cleaned",
      regexp_replace(col("amount"), "\\$", "").cast("double")
    )

    val stats = transactionsCleaned.agg(
      mean("amount_cleaned").as("moyenne"),
      expr("percentile_approx(amount_cleaned, 0.5)").as("mediane"),
      min("amount_cleaned").as("minimum"),
      max("amount_cleaned").as("maximum")
    )

    val transactionsWithTranches = transactionsCleaned.withColumn(
      "tranche",
      when(col("amount_cleaned") < 10, "< 10 €")
        .when(col("amount_cleaned") >= 10 && col("amount_cleaned") < 50, "10–50 €")
        .when(col("amount_cleaned") >= 50 && col("amount_cleaned") <= 200, "50–200 €")
        .otherwise("> 200 €")
    )
    
    val distribution = transactionsWithTranches
      .groupBy("tranche")
      .agg(
        count("*").as("nombre_transactions"),
        round(avg("amount_cleaned"), 2).as("montant_moyen")
      )
      .orderBy("tranche")

    distribution.show()

    val total = transactionsCleaned.count()

    val distributionWithPct = transactionsWithTranches
      .groupBy("tranche")
      .agg(
        count("*").as("nombre"),
        round(count("*") * 100.0 / total, 2).as("pourcentage")
      )
      .orderBy("tranche")

    distributionWithPct.show()

    stats.show()

    //STEP 5

    transactionsDF.select("date").show(5, truncate = false)

    val transactionsWithDate = transactionsDF.withColumn(
      "date_timestamp",
      to_timestamp(col("date"), "yyyy-MM-dd HH:mm:ss")
    )

    val transactionsWithTime = transactionsWithDate.withColumn(
      "heure", hour(col("date_timestamp"))
    ).withColumn(
      "jour_semaine", dayofweek(col("date_timestamp"))  // 1 = Dimanche, 2 = Lundi, etc.
    ).withColumn(
      "mois", month(col("date_timestamp"))
    )

    .withColumn(
      "nom_jour", 
      date_format(col("date_timestamp"), "EEEE")  // "Monday", "Tuesday", etc.
    )

    val transactionsParHeure = transactionsWithTime
      .groupBy("heure")
      .agg(count("*").as("nombre_transactions"))
      .orderBy("heure")

    transactionsParHeure.show(24)  // Affiche les 24 heures

    val transactionsParJour = transactionsWithTime
      .groupBy("jour_semaine")
      .agg(count("*").as("nombre_transactions"))
      .orderBy("jour_semaine")

    transactionsParJour.show()

    val transactionsParJourNom = transactionsWithTime
      .groupBy("nom_jour", "jour_semaine")  // Grouper par les deux colonnes
      .agg(count("*").as("nombre_transactions"))
      .orderBy("jour_semaine")  // Maintenant jour_semaine est disponible
      .select("nom_jour", "nombre_transactions")  // Sélectionner seulement ce qu'on veut afficher

    transactionsParJourNom.show()

    // Calculer la moyenne de transactions par heure
    val moyenneParHeure = transactionsParHeure.agg(avg("nombre_transactions")).first().getDouble(0)

    // Identifier les heures avec beaucoup plus de transactions que la moyenne
    val heuresActives = transactionsParHeure
      .withColumn("ecart_moyenne", col("nombre_transactions") - moyenneParHeure)
      .filter(col("nombre_transactions") > moyenneParHeure * 1.5)  // 50% au-dessus de la moyenne
      .orderBy(desc("nombre_transactions"))

    heuresActives.show()

    val totalTransactions = transactionsWithTime.count()

    val transactionsParHeurePct = transactionsParHeure
      .withColumn("pourcentage", round(col("nombre_transactions") * 100.0 / totalTransactions, 2))
      .orderBy(desc("nombre_transactions"))

    transactionsParHeurePct.show(24)

    println("=" * 80)
    println("PARTIE 3 – Enrichissement métier (MCC & erreurs)")
    println("=" * 80)

    //STEP 6 Jointure avec les MCC

    // Créer une liste de toutes les colonnes (codes MCC)
    val mccColumns = mccCodesDF.columns

    // Utiliser stack pour transformer en format (code, description)
    val mccCodesFormatted = mccCodesDF.select(
      expr(s"stack(${mccColumns.length}, ${mccColumns.map(c => s"'$c', `$c`").mkString(", ")}) as (code, description)")
    ).filter(col("description").isNotNull)  // Enlever les valeurs nulles

    mccCodesFormatted.show(10)

    val transactionsWithMcc = transactionsDF.withColumn(
      "mcc_code",
      col("mcc").cast("string")  // S'assurer que c'est une string pour la jointure
    )

    val transactionsWithCategory = transactionsWithMcc
      .join(
        mccCodesFormatted,
        col("mcc_code") === col("code"),
        "left"  // left join pour garder toutes les transactions même sans MCC
      )
      .withColumnRenamed("description", "merchant_category")

    val top10Categories = transactionsWithCategory
      .groupBy("merchant_category")
      .agg(
        count("*").as("nombre_transactions")
      )
      .orderBy(desc("nombre_transactions"))
      .limit(10)

    top10Categories.show(truncate = false)

    val transactionsWithAmount = transactionsWithCategory.withColumn(
      "amount_cleaned",
      regexp_replace(col("amount"), "\\$", "").cast("double")
    )

    val montantMoyenParCategorie = transactionsWithAmount
      .groupBy("merchant_category")
      .agg(
        count("*").as("nombre_transactions"),
        round(avg("amount_cleaned"), 2).as("montant_moyen")
      )
      .orderBy(desc("montant_moyen"))

    montantMoyenParCategorie.show(20, truncate = false)

    val analyseRisque = transactionsWithAmount
      .groupBy("merchant_category")
      .agg(
        count("*").as("volume"),
        round(avg("amount_cleaned"), 2).as("montant_moyen"),
        round(max("amount_cleaned"), 2).as("montant_max"),
        round(min("amount_cleaned"), 2).as("montant_min")
      )
      .filter(col("merchant_category").isNotNull)  // Enlever les catégories nulles
      .orderBy(desc("montant_moyen"))

    analyseRisque.show(20, truncate = false)


    //STEP 7 : Analyse des erreurs
    //À partir de la colonne errors dans transactions_data.csv, identifier les types d'erreurs les plus fréquents, le taux d'erreur par carte et par client.
    // Indice : Un client avec beaucoup d'erreurs est-il suspect ?

    val transactionsAvecErreurs = transactionsDF.filter(col("errors").isNotNull)
    println(s"Nombre de transactions avec erreurs: ${transactionsAvecErreurs.count()}")

    transactionsAvecErreurs.show(20)

    val tauxErreurGlobal = (transactionsAvecErreurs.count().toDouble / transactionsDF.count() * 100)
    println(f"Taux d'erreur global: ${tauxErreurGlobal}%.2f%%")

    val tauxErreurParCarteComplet = transactionsDF
      .groupBy("card_id")
      .agg(
        count("*").as("total_transactions"),
        sum(when(col("errors").isNotNull, 1).otherwise(0)).as("transactions_avec_erreurs")
      )
      .withColumn(
        "pourcentage_erreurs",
        round(col("transactions_avec_erreurs") * 100.0 / col("total_transactions"), 2)
      )
      .orderBy(desc("pourcentage_erreurs"))

    tauxErreurParCarteComplet.show(20)

    //STEP 8 : Création d'indicateurs
    //Créer les indicateurs suivants : nombre de transactions par carte et par jour, montant total par carte et par jour, nombre de villes différentes utilisées par carte, ratio de transactions avec erreur.

    println("=" * 80)
    println("STEP 8 : Création d'indicateurs de risque")
    println("=" * 80)

    // Nettoyage du montant (enlever le $)
    val transactionsWithoutDollar= transactionsDF.withColumn(
      "amount_clean",
      regexp_replace(col("amount"), "\\$", "").cast("double")
    )

    // Ajouter la colonne date (jour uniquement)
    val transactionsDateDay = transactionsWithoutDollar.withColumn(
      "date_jour",
      to_date(col("date"))
    )

    // --- Indicateur 1 & 2 : Nb transactions et montant total par carte par jour ---
    println("\n📊 Indicateur 1 & 2 : Transactions et montants par carte par jour")
    
    val transactionsParCarteEtJour = transactionsDateDay
      .groupBy("card_id", "date_jour")
      .agg(
        count("*").as("nb_transactions_jour"),
        round(sum("amount_clean"), 2).as("montant_total_jour")
      )
      .orderBy(desc("nb_transactions_jour"))

    println("Top 20 cartes les plus actives par jour :")
    transactionsParCarteEtJour.show(20)

    // Statistiques globales
    println("Statistiques sur les transactions par carte par jour :")
    transactionsParCarteEtJour.select(
      round(avg("nb_transactions_jour"), 2).as("moyenne_tx_jour"),
      max("nb_transactions_jour").as("max_tx_jour"),
      round(avg("montant_total_jour"), 2).as("moyenne_montant_jour"),
      round(max("montant_total_jour"), 2).as("max_montant_jour")
    ).show()

    // --- Indicateur 3 : Nombre de villes différentes par carte ---
    println("\n📊 Indicateur 3 : Nombre de villes différentes utilisées par carte")
    
    val villesParCarte = transactionsDF
      .filter(col("merchant_city").isNotNull && col("merchant_city") =!= "ONLINE")
      .groupBy("card_id")
      .agg(
        countDistinct("merchant_city").as("nb_villes_differentes")
      )
      .orderBy(desc("nb_villes_differentes"))

    println("Top 20 cartes avec le plus de villes différentes :")
    villesParCarte.show(20)

    // Distribution du nombre de villes par carte
    println("Distribution du nombre de villes par carte :")
    villesParCarte
      .groupBy("nb_villes_differentes")
      .agg(count("*").as("nb_cartes"))
      .orderBy("nb_villes_differentes")
      .show(15)

    // --- Indicateur 4 : Ratio de transactions avec erreur par carte ---
    println("\n📊 Indicateur 4 : Ratio de transactions avec erreur par carte")
    
    val ratioErreursParCarte = transactionsDF
      .groupBy("card_id")
      .agg(
        count("*").as("total_transactions"),
        sum(when(col("errors").isNotNull && col("errors") =!= "", 1).otherwise(0)).as("nb_erreurs")
      )
      .withColumn(
        "ratio_erreur",
        round(col("nb_erreurs") / col("total_transactions"), 4)
      )
      .filter(col("nb_erreurs") > 0)
      .orderBy(desc("ratio_erreur"))

    println("Top 20 cartes avec le plus haut ratio d'erreurs :")
    ratioErreursParCarte.show(20)

    // --- DataFrame combiné avec tous les indicateurs ---
    println("\n📊 INDICATEURS COMBINÉS PAR CARTE")
    
    val indicateursParCarte = transactionsParCarteEtJour
      .groupBy("card_id")
      .agg(
        max("nb_transactions_jour").as("max_tx_jour"),
        round(max("montant_total_jour"), 2).as("max_montant_jour"),
        round(avg("nb_transactions_jour"), 2).as("avg_tx_jour"),
        round(avg("montant_total_jour"), 2).as("avg_montant_jour")
      )
      .join(villesParCarte, Seq("card_id"), "left")
      .join(
        ratioErreursParCarte.select("card_id", "ratio_erreur"),
        Seq("card_id"),
        "left"
      )
      .na.fill(0, Seq("nb_villes_differentes", "ratio_erreur"))
      .orderBy(desc("max_tx_jour"))

    println("Vue consolidée des indicateurs par carte (Top 30) :")
    indicateursParCarte.show(30)

    // Sauvegarde pour le step 9
    println("\n✅ Indicateurs créés avec succès!")

    //STEP 9 : Détection de comportements suspects
    // Identifier les cartes avec plus de X transactions par jour, des transactions dans plus de trois villes 
    // ou un montant total journalier élevé. Produire un DataFrame suspicious_cards.

    println("=" * 80)
    println("STEP 9 : Détection de comportements suspects")
    println("=" * 80)

    // Définition des seuils de détection (à ajuster selon le contexte métier)
    val SEUIL_TX_PAR_JOUR = 10        // Plus de 10 transactions/jour = suspect
    val SEUIL_VILLES = 3              // Plus de 3 villes différentes = suspect
    val SEUIL_MONTANT_JOUR = 5000.0   // Plus de 5000€/jour = suspect
    val SEUIL_RATIO_ERREUR = 0.1      // Plus de 10% d'erreurs = suspect

    println(s"\n🎯 Seuils de détection :")
    println(s"  • Max transactions/jour > $SEUIL_TX_PAR_JOUR")
    println(s"  • Villes différentes > $SEUIL_VILLES")
    println(s"  • Montant total/jour > $SEUIL_MONTANT_JOUR €")
    println(s"  • Ratio erreurs > ${SEUIL_RATIO_ERREUR * 100}%")

    // Création du DataFrame des cartes suspectes avec score de risque
    val suspiciousCards = indicateursParCarte
      .withColumn("flag_tx_elevees", 
        when(col("max_tx_jour") > SEUIL_TX_PAR_JOUR, 1).otherwise(0))
      .withColumn("flag_multi_villes", 
        when(col("nb_villes_differentes") > SEUIL_VILLES, 1).otherwise(0))
      .withColumn("flag_montant_eleve", 
        when(col("max_montant_jour") > SEUIL_MONTANT_JOUR, 1).otherwise(0))
      .withColumn("flag_erreurs", 
        when(col("ratio_erreur") > SEUIL_RATIO_ERREUR, 1).otherwise(0))
      .withColumn("score_risque",
        col("flag_tx_elevees") + col("flag_multi_villes") + 
        col("flag_montant_eleve") + col("flag_erreurs"))
      .filter(col("score_risque") > 0)  // Garder uniquement les cartes avec au moins 1 flag
      .orderBy(desc("score_risque"), desc("max_montant_jour"))

    // Statistiques sur les cartes suspectes
    println("\n📊 RÉSUMÉ DES CARTES SUSPECTES :")
    
    val totalCartesAnalysees = indicateursParCarte.count()
    val totalCartesSuspectes = suspiciousCards.count()
    
    println(s"  • Cartes analysées : $totalCartesAnalysees")
    println(s"  • Cartes suspectes : $totalCartesSuspectes")
    println(f"  • Taux de suspicion : ${totalCartesSuspectes.toDouble / totalCartesAnalysees * 100}%.2f%%")

    // Détail par critère
    println("\n📋 Détail par critère de suspicion :")
    println(s"  • Cartes avec > $SEUIL_TX_PAR_JOUR tx/jour : " + 
      suspiciousCards.filter(col("flag_tx_elevees") === 1).count())
    println(s"  • Cartes avec > $SEUIL_VILLES villes : " + 
      suspiciousCards.filter(col("flag_multi_villes") === 1).count())
    println(s"  • Cartes avec > $SEUIL_MONTANT_JOUR €/jour : " + 
      suspiciousCards.filter(col("flag_montant_eleve") === 1).count())
    println(s"  • Cartes avec > ${SEUIL_RATIO_ERREUR * 100}% erreurs : " + 
      suspiciousCards.filter(col("flag_erreurs") === 1).count())

    // Distribution par score de risque
    println("\n📈 Distribution par score de risque :")
    suspiciousCards
      .groupBy("score_risque")
      .agg(count("*").as("nb_cartes"))
      .orderBy(desc("score_risque"))
      .show()

    // Top 30 cartes les plus suspectes (score le plus élevé)
    println("\n🚨 TOP 30 CARTES LES PLUS SUSPECTES :")
    suspiciousCards
      .select(
        "card_id", 
        "score_risque",
        "max_tx_jour", 
        "max_montant_jour", 
        "nb_villes_differentes", 
        "ratio_erreur",
        "flag_tx_elevees",
        "flag_multi_villes",
        "flag_montant_eleve",
        "flag_erreurs"
      )
      .show(30, truncate = false)

    // Cartes à très haut risque (score >= 3)
    val cartesHautRisque = suspiciousCards.filter(col("score_risque") >= 3)
    println(s"\n⚠️  CARTES À TRÈS HAUT RISQUE (score >= 3) : ${cartesHautRisque.count()}")
    cartesHautRisque.show(20, truncate = false)

    // Export du DataFrame suspicious_cards pour analyse ultérieure
    println("\n💾 DataFrame 'suspiciousCards' créé avec " + suspiciousCards.count() + " cartes suspectes")
    
    println("\n✅ Step 9 terminé avec succès!")


    // ========================================================================
    // STEP 10 : Synthèse finale
    // ========================================================================
    // Synthèse écrite répondant aux questions : 
    // - Quels patterns principaux sont observés ?
    // - Quels indicateurs semblent utiles pour un futur modèle ?
    // - Quelles limites présentent ces données ?

    println("=" * 80)
    println("STEP 10 : Synthèse finale et Bonus")
    println("=" * 80)

    // -----------------------------------------------------------------------
    // BONUS 1 : Comparaison clients normaux vs clients suspects
    // -----------------------------------------------------------------------
    println("\n📊 BONUS 1 : Comparaison clients normaux vs suspects")

    // Récupérer les card_id suspects
    val cardIdsSuspects = suspiciousCards.select("card_id")

    // Joindre avec cardsDF pour avoir les client_id
    val clientsSuspects = cardIdsSuspects
      .join(cardsDF.select(col("id").as("card_id"), col("client_id")), Seq("card_id"))
      .select("client_id")
      .distinct()

    // Statistiques des clients suspects
    val statsClientsSuspects = usersDF
      .join(clientsSuspects, usersDF("id") === clientsSuspects("client_id"), "inner")
      .agg(
        count("*").as("nb_clients"),
        round(avg("current_age"), 1).as("age_moyen"),
        round(avg("credit_score"), 0).as("credit_score_moyen"),
        round(avg(regexp_replace(col("yearly_income"), "[$,]", "").cast("double")), 0).as("revenu_moyen"),
        round(avg(regexp_replace(col("total_debt"), "[$,]", "").cast("double")), 0).as("dette_moyenne")
      )

    // Statistiques des clients normaux (non suspects)
    val statsClientsNormaux = usersDF
      .join(clientsSuspects, usersDF("id") === clientsSuspects("client_id"), "left_anti")
      .agg(
        count("*").as("nb_clients"),
        round(avg("current_age"), 1).as("age_moyen"),
        round(avg("credit_score"), 0).as("credit_score_moyen"),
        round(avg(regexp_replace(col("yearly_income"), "[$,]", "").cast("double")), 0).as("revenu_moyen"),
        round(avg(regexp_replace(col("total_debt"), "[$,]", "").cast("double")), 0).as("dette_moyenne")
      )

    println("\n🔴 Profil des CLIENTS SUSPECTS :")
    statsClientsSuspects.show(truncate = false)

    println("🟢 Profil des CLIENTS NORMAUX :")
    statsClientsNormaux.show(truncate = false)

    // Comparaison côte à côte
    println("📈 Comparaison SUSPECTS vs NORMAUX :")
    val comparaison = statsClientsSuspects.withColumn("type", lit("SUSPECTS"))
      .union(statsClientsNormaux.withColumn("type", lit("NORMAUX")))
      .select("type", "nb_clients", "age_moyen", "credit_score_moyen", "revenu_moyen", "dette_moyenne")
    comparaison.show(truncate = false)

    // -----------------------------------------------------------------------
    // BONUS 2 : Export en Parquet
    // -----------------------------------------------------------------------
    println("\n💾 BONUS 2 : Sauvegarde des résultats en Parquet")

    // Créer le dossier output s'il n'existe pas
    suspiciousCards
      .write
      .mode("overwrite")
      .parquet("archive/output/suspicious_cards.parquet")
    println("  ✅ Fichier sauvegardé : archive/output/suspicious_cards.parquet")

    indicateursParCarte
      .write
      .mode("overwrite")
      .parquet("archive/output/indicateurs_par_carte.parquet")
    println("  ✅ Fichier sauvegardé : archive/output/indicateurs_par_carte.parquet")

    // -----------------------------------------------------------------------
    // BONUS 3 : Score de risque enrichi
    // -----------------------------------------------------------------------
    println("\n🎯 BONUS 3 : Score de risque enrichi")

    // Calcul d'un score de risque pondéré (0-100)
    val scoreRisqueEnrichi = suspiciousCards
      .withColumn("score_pondere",
        // Pondération : transactions élevées (25), multi-villes (30), montant (25), erreurs (20)
        col("flag_tx_elevees") * 25 +
        col("flag_multi_villes") * 30 +
        col("flag_montant_eleve") * 25 +
        col("flag_erreurs") * 20
      )
      .withColumn("niveau_risque",
        when(col("score_pondere") >= 75, "CRITIQUE")
        .when(col("score_pondere") >= 50, "ÉLEVÉ")
        .when(col("score_pondere") >= 25, "MODÉRÉ")
        .otherwise("FAIBLE")
      )
      .orderBy(desc("score_pondere"))

    println("Distribution par niveau de risque :")
    scoreRisqueEnrichi
      .groupBy("niveau_risque")
      .agg(
        count("*").as("nb_cartes"),
        round(avg("max_montant_jour"), 2).as("montant_moyen_jour")
      )
      .orderBy(desc("nb_cartes"))
      .show()

    println("Top 20 cartes avec le score de risque le plus élevé :")
    scoreRisqueEnrichi
      .select("card_id", "score_pondere", "niveau_risque", "max_tx_jour", 
              "max_montant_jour", "nb_villes_differentes", "ratio_erreur")
      .show(20, truncate = false)

    // -----------------------------------------------------------------------
    // SYNTHÈSE ÉCRITE
    // -----------------------------------------------------------------------
    println("\n" + "=" * 80)
    println("📝 SYNTHÈSE ET CONCLUSIONS")
    println("=" * 80)

    println("""
    |
    | ┌─────────────────────────────────────────────────────────────────────────────┐
    | │                    1. PATTERNS PRINCIPAUX OBSERVÉS                          │
    | └─────────────────────────────────────────────────────────────────────────────┘
    |
    |   • Distribution des montants : La majorité des transactions sont de faible 
    |     montant (< 50€). Les transactions élevées (> 200€) sont relativement rares
    |     et méritent une attention particulière.
    |
    |   • Patterns temporels : Certaines heures présentent des pics d'activité 
    |     (généralement en journée). Les transactions nocturnes peuvent être suspectes.
    |
    |   • Comportement géographique : Les cartes utilisées dans de nombreuses villes
    |     différentes sur une courte période sont potentiellement compromises.
    |
    |   • Taux d'erreur : Un taux d'erreur élevé par carte peut indiquer des 
    |     tentatives de fraude (essais multiples, cartes volées testées).
    |
    | ┌─────────────────────────────────────────────────────────────────────────────┐
    | │              2. INDICATEURS UTILES POUR UN FUTUR MODÈLE ML                  │
    | └─────────────────────────────────────────────────────────────────────────────┘
    |
    |   ✓ Vélocité : Nombre de transactions par carte par jour
    |   ✓ Volume financier : Montant total journalier par carte
    |   ✓ Mobilité géographique : Nombre de villes différentes
    |   ✓ Fiabilité : Ratio de transactions avec erreur
    |   ✓ Écart au comportement habituel : Comparaison avec la moyenne du client
    |   ✓ Catégorie MCC : Certaines catégories plus risquées (paris, transferts)
    |   ✓ Type de transaction : Online vs physique (chip/swipe)
    |   ✓ Heure de transaction : Transactions à des heures inhabituelles
    |
    | ┌─────────────────────────────────────────────────────────────────────────────┐
    | │                      3. LIMITES DES DONNÉES                                 │
    | └─────────────────────────────────────────────────────────────────────────────┘
    |
    |   ⚠ Absence de labels : Pas de colonne "fraude confirmée" pour validation
    |     → Impossible de mesurer la précision de notre détection
    |
    |   ⚠ Données incomplètes : Valeurs nulles dans certaines colonnes (MCC, errors)
    |     → Peut fausser les statistiques
    |
    |   ⚠ Seuils arbitraires : Les seuils de détection sont définis manuellement
    |     → Nécessitent une calibration avec des experts métier
    |
    |   ⚠ Pas de contexte client : Pas d'historique du comportement "normal"
    |     → Difficile de détecter les anomalies par rapport à l'habitude
    |
    |   ⚠ Données statiques : Pas de mise à jour en temps réel
    |     → Un vrai système de fraude nécessite du streaming
    |
    | ┌─────────────────────────────────────────────────────────────────────────────┐
    | │                         RECOMMANDATIONS                                     │
    | └─────────────────────────────────────────────────────────────────────────────┘
    |
    |   1. Enrichir les données avec des labels de fraude confirmée
    |   2. Implémenter un système de scoring en temps réel (Spark Streaming)
    |   3. Créer des profils de comportement par client pour détecter les anomalies
    |   4. Ajouter des features temporelles (jour/nuit, weekend, jours fériés)
    |   5. Intégrer un modèle de Machine Learning (Random Forest, XGBoost)
    |
    """.stripMargin)

    println("=" * 80)
    println("✅ TP TERMINÉ AVEC SUCCÈS !")
    println("=" * 80)
    
    spark.stop()
  }
}