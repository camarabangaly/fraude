# Détection de fraude bancaire en temps réel

## 1. Architecture
```mermaid
flowchart LR
  G["Générateur (normal ou dérive)"] --> K["Kafka 4.1 (KRaft)"]
  K --> S["Spark Structured Streaming"]
  R[("MLflow Registry @production")] --> S
  S --> M[("MySQL : predictions, alerts")]
  M --> F["Grafana"]
  D["Données : DVC + Pandera"] --> P["Features Spark"] --> T["Optuna + quality gate"] --> R
  A["Airflow"] --> E["Evidently : drift check"]
  M --> E
  E --> M
  A --> T
  M --> T
```

## 2. Données et modèle
- 50 000 transactions simulées avec une graine fixe, dont 997 fraudes (environ 2 %).
- Scikit-learn (Random Forest ou Gradient Boosting), 10 essais Optuna suivis dans MLflow.
- Modèle v1 : PR-AUC 0,696, rappel 71 %, précision 50 %.
- **PR-AUC** : avec 2 % de fraudes, l'exactitude est trompeuse.
- **Quality gate** : PR-AUC >= 0,60 et pas de recul de plus de 0,01 face à `@production`.
- **Seuil d'alerte** choisi avec le score F2, qui favorise le rappel.

## 3. Dérive et réaction
Dérive injectée : montants multipliés par 3 et nouveaux pays (US, CN, AE).

| Phase | Modèle | Alertes | Rappel | Précision |
|---|---|---|---|---|
| Normal | v2 | 2,3 % | 70 % | 52 % |
| Dérive | v3 | 13,7 % | 96 % | 14 % |
| Après réentraînement | v4 | 3,1 % | 74 % | 52 % |

- Evidently a mesuré 43 % puis 57 % de variables en dérive (alerte à partir de 30 %).
- Après la v4, la référence restait surtout normale. La v5, entraînée après la fin du flux dérivé,
  a ramené la dérive à 0 % (PR-AUC 0,668 contre 0,634 pour la v4).
- La ligne v4 repose sur 38 fraudes seulement : ces chiffres restent indicatifs.

## 4. Orchestration, surveillance et CI
- `fraud_drift_check` (toutes les 10 min) : au retour du trafic normal, la dérive a été détectée,
  les 6 tâches ont réussi et un nouveau modèle a été promu. Ensuite, le réentraînement a été ignoré.
- `fraud_weekly_retrain` : un modèle moins bon (PR-AUC 0,688 contre 0,760) a été refusé par le quality gate.
- Grafana : 95,5 % des 40 148 transactions enregistrées traitées en moins de 2 s, avec des pics
  d'environ 11 s. Ce total inclut les essais du premier consumer Python.
- GitHub Actions : réussite, échec provoqué (seuil à 0,99), puis correction.

## 5. Limites
- L'objectif de 2 s n'est pas tenu à 100 % sur une machine de 7 Go.
- Les étiquettes de fraude sont disponibles immédiatement, ce qui est irréaliste.
- La première correction de dérive a été lancée à la main ; la boucle automatique a été validée ensuite.
- Mots de passe en clair, un seul broker Kafka, Airflow en mode standalone.

## 6. Validation complémentaire (28 décembre)
- Deux réentraînements ont été refusés par le quality gate (PR-AUC 0,592 contre 0,648).
- Avec de nouvelles données, la v7 a été promue (PR-AUC 0,708 contre 0,709, dans la tolérance de 0,01).
- En temps réel sur 5 647 transactions dérivées : 3,0 % d'alertes, rappel 73 %, précision 57 %.
