# Airflow-Data-Pipeline - Notes pour Entretien

## Pitch (30 secondes)
"J'ai construit un pipeline de donnees orchestre par Apache Airflow,
dockerise avec docker-compose (Airflow + PostgreSQL). Le DAG quotidien
extrait les ventes retail, valide la qualite des donnees, transforme
avec PySpark (agregations store et produit), charge les resultats
dans PostgreSQL, et envoie une notification de completion."

## Questions frequentes

### "Airflow vs ADF vs Prefect - pourquoi Airflow ?"
Airflow est le standard open-source pour l'orchestration. Il est
cloud-agnostique (pas de vendor lock-in), a un enorme ecosysteme
de providers (1000+ integrations), et permet d'ecrire des DAGs
en Python pur. ADF est mieux pour du full Azure, Prefect pour
des workflows plus dynamiques.

### "Expliquez le BranchPythonOperator."
Il permet de prendre des decisions dans le DAG. Ici, check_source
verifie si des donnees existent pour le jour. Si oui -> extract.
Si non -> skip_pipeline. Ca evite des erreurs inutiles les jours
sans donnees (weekends, jours feries).

### "Comment gerez-vous l'idempotence ?"
Trois mecanismes : (1) le parametre {{ ds }} (execution date) rend
chaque run deterministe, (2) ON CONFLICT DO UPDATE en SQL pour les
upserts, (3) Spark write mode "overwrite" sur les fichiers intermediaires.
On peut relancer n'importe quel jour sans creer de doublons.

### "Comment faire du backfill ?"
airflow dags backfill --start-date 2024-01-01 --end-date 2024-01-31
Chaque jour est traite comme un run independant grace au {{ ds }}.
catchup=False empeche le backfill automatique au demarrage.

### "Pourquoi TaskGroup plutot que SubDAG ?"
SubDAGs sont deprecies depuis Airflow 2.0. TaskGroup offre le meme
regroupement visuel sans les problemes de deadlock et de pool
que les SubDAGs avaient.

### "Comment monitorer le pipeline ?"
(1) Airflow UI native (gantt chart, tree view, logs par task),
(2) email_on_failure envoie un mail si un task echoue,
(3) le task send_notification envoie un resume a chaque run,
(4) healthcheck Docker sur webserver et scheduler.

### "Comment testez-vous les DAGs ?"
Trois niveaux : (1) test de parsing (DagBag sans erreurs),
(2) test de structure (tasks et schedule corrects),
(3) test unitaire des fonctions de transformation (PySpark local).
