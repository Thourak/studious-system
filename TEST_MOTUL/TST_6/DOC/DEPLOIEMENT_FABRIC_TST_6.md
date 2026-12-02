# Déploiement du hub HRIS (TST_6) sur Fabric Motul : objets et process

Établi le 2026-12-02 à partir du [guide de mise en service](../GUIDE_MISE_EN_SERVICE.md), du [README](../README.md), de la [conformité](CONFORMITE_TST_6.md) et du Terraform du dépôt PRJ-ADO-MGE-AZR-CORP-HRIS-CORE, avec les décisions du projet sur Git (nouveau dépôt à 3 branches) et sur la promotion par pipeline de déploiement Fabric. **Document de préparation : rien n'a été déployé ni exécuté.** Là où il diffère du guide (étape B : connexion Git sur le seul dossier `TST_6`), il décrit le mode retenu pour les environnements Motul.

**Conventions**
- VAL = recette (le jeu de valeurs et `env_code` s'appellent `UAT`). Environnements et workspaces en majuscules (DEV, VAL, PRD), branches en minuscules (`dev`, `val`, `prod`).
- `[à valider]` : recommandation ou comportement Fabric à confirmer. `[à prouver]` : non documenté, à vérifier au premier déploiement ou au premier run.
- « Compte de service » : défini en section 3.

## 1. Environnements

- 3 workspaces Fabric dans le tenant Motul (le coffre n'est lisible que depuis ce tenant), chacun relié à une branche Git et à un stage du pipeline de déploiement :
  - **DEV** : workspace sans « PRD » ; branche `dev` ; stage Développement ; jeu de valeurs de base
  - **VAL** : workspace sans « PRD » ; branche `val` ; stage Test ; jeu de valeurs `UAT`
  - **PRD** : workspace contenant « PRD » ; branche `prod` ; stage Production ; jeu de valeurs `PRD`
- Règle de nommage bloquante : « PRD » en majuscules si et seulement si c'est la production
  - `prd` ou `Prd` : rien n'est jamais publié vers ADP
  - un autre workspace contenant « PRD » (ex. `PREPRD`) : risque de publication
  - la règle vaut pour TOUS les workspaces, y compris les workspaces de feature (branch out) et ceux que le pipeline de déploiement créerait à la volée (nom par défaut sans « PRD ») : créer et nommer les 3 workspaces à l'avance
- Noms de workspace stables : ils sont lus par les notebooks (chemins OneLake, garde ADP)

## 2. Capacité et paramètres Fabric

- Capacité Fabric affectée à chacun des 3 workspaces (nécessaire aussi à leur assignation au pipeline de déploiement)
- Runtime Fabric 1.3 par défaut dans chaque workspace (paramètres Spark)
- Paramètres du tenant Fabric (hors doc du dépôt, à confirmer avec l'admin Fabric) autorisant, pour les groupes concernés : intégration Git, variable library, pipelines de données, notebooks, Lakehouse à schémas, pipelines de déploiement

## 3. Identités et droits

### Compte de service

- Compte partagé, de type **utilisateur** et non principal de service : la lecture de la variable library par notebook ne supporte pas un principal de service (`t6_vl_hris.md`)
- Utilisé uniquement par l'opérateur de montée de version, jamais par les développeurs ; membre du groupe `admin/déploiement`
- Utilisateur dédié dans Azure DevOps, niveau d'accès suffisant ; authentification et MFA à valider avec la sécurité Motul
- Droits portés :
  - rôle de workspace sur DEV, VAL et PRD (admin sur VAL et PRD pour la connexion Git ; Member ou Admin sur la source et la cible de chaque déploiement `[à valider]`)
  - admin du pipeline de déploiement
  - écriture Git sur `val` et `prod` (voir 6)
  - lecture des secrets (voir 4)
  - accès à la capacité et aux connexions ; propriétaire de la connexion Outlook (voir 12) et des planifications (identité d'un run planifié non documentée : `[à prouver]` au premier run planifié)
- Le compte masque l'opérateur : consigner son nom dans chaque commit de montée de version (voir 7)

### Groupes Entra ID (proposition : la doc impose les droits, pas les groupes)

- `admin/déploiement` : compte de service + administrateurs désignés
  - rôle de workspace permettant de créer, exécuter et synchroniser Git sur DEV, VAL et PRD
  - admin du pipeline de déploiement
  - écriture Git sur `val` et `prod`
- `développeurs`
  - même rôle de workspace sur DEV uniquement
  - écriture Git sur `dev`, lecture sur `val` et `prod`
  - aucun accès au pipeline de déploiement ni rôle d'édition sur VAL et PRD
- `exploitation` : rôle de workspace limité (exécution, suivi) + accès au point de terminaison SQL du Lakehouse pour la requête de diagnostic
- `lecteurs de données personnelles` : rôle OneLake sur les 11 tables contenant des données personnelles ; ces rôles ne sont pas versionnés dans Git : à créer à la main dans chaque workspace
- `lecture secrets` : Key Vault Secrets User sur le coffre (voir 4) ; membres : compte de service et utilisateurs qui lancent les notebooks à la main
- Liste de diffusion des notifications : adresses des destinataires actuels (voir 12)

## 4. Key Vault et secrets

- Coffre `kvt-mge-azr-hris-ts-prd` (existant, autorisation RBAC) : utilisé par DEV, VAL et PRD pour les secrets TalentSoft ; en PRD, il porte aussi les secrets ADP (`key_vault_url_adp`)
- Rôle **Key Vault Secrets User** (lecture seule, jamais d'écriture) pour le groupe `lecture secrets` ; identités à autoriser :
  - l'utilisateur courant (tests manuels)
  - le compte de service (runs lancés par pipeline ou planification)
- Affectation faite par les administrateurs Motul (les assignations de rôles ne sont pas dans Terraform)
- Secrets TalentSoft, tous environnements : `client-id-ts`, `client-secret-ts` ; à renouveler si l'historique de l'ancien dépôt (studious-system) contient d'anciens identifiants : le nouveau dépôt n'efface pas cette exposition
- Secrets ADP, PRD seulement : `client-id-adp`, `client-secret-adp`, `MOTUL-SA-cer`, `motulsa-auth-key`
- Vérifier que les secrets ne contiennent pas le placeholder `xxxxxx` posé par Terraform : le test OK/VIDE de l'annexe B du guide ne le détecte pas
- Aucun secret dans le code, la variable library, les paramètres ni le dépôt Git (noms de secrets seulement)
- Ne pas retirer les rôles existants des Function Apps et de Synapse : Azure reste la référence pendant la non-régression

## 5. Réseau

- Sorties HTTPS depuis Fabric vers `motul.talent-soft.com`, `accounts.eu.adp.com`, `geo.api.gouv.fr`
- Si le coffre est derrière un pare-feu : point de terminaison privé managé depuis chaque workspace (limite de 64 par coffre)

## 6. Git et code

### Dépôt

- Nouveau dépôt dédié au hub, hébergé par l'organisation (Azure DevOps Repos), sans reprise de l'historique de studious-system
- Dépôt initialisé (au moins 1 commit), 3 branches créées à partir de ce commit, même dossier Git dans les 3 connexions Fabric
- Rôle de Git : enregistrer la version des objets de chaque workspace. Ce n'est PAS le mécanisme de promotion (voir 7)

### Branches

- `dev` : branche par défaut, reliée au workspace DEV ; PR et merges libres ; branches de travail `feature/*` et `fix/*`, éphémères (issues de `dev`, supprimées après merge)
- `val` et `prod` : alimentées UNIQUEMENT par un commit depuis leur propre workspace (commit Fabric, ni PR ni merge)
- Aucun merge, cherry-pick ni PR entre `dev`, `val` et `prod` : trois historiques indépendants (identifiants logiques des `.platform` propres à chaque branche : à constater au premier commit)
- Les 3 branches contiennent les mêmes fichiers (jeux `UAT` et `PRD` inclus) : l'environnement réel est défini par le workspace (nom + jeu actif), pas par la branche

### Droits Git

- `dev` : développeurs en lecture/écriture (push, PR, merge, création et suppression de branches de travail), sans autre restriction
  - si une politique de PR est imposée sur `dev`, le workspace DEV ne peut plus committer directement dedans : travailler en branche de travail
- `val` et `prod` : lecture seule pour tous, sauf le groupe `admin/déploiement` qui seul écrit (commit depuis le workspace Fabric) et pose les tags
- Création de branches et de tags : réservée au groupe `admin/déploiement` pour les noms `val`, `prod`, les tags et les préfixes réservés (`release/*`, `hotfix/*`) ; les développeurs créent librement `dev`, `feature/*`, `fix/*`
- Pas de politique « PR obligatoire » sur `val` et `prod` : le commit Fabric est un push direct, bloqué sans droit de contournement ; la protection repose sur la restriction d'écriture au groupe `admin/déploiement` `[à valider]`
- Interdits sur `val` et `prod`, pour tous y compris le groupe : force-push, suppression de la branche
- Admin du dépôt et admin Fabric : administrateurs de plein droit ; nombre limité, usage exceptionnel et tracé
- Mise en oeuvre Azure DevOps : permissions de branche `Contribute`, `Create branch` et `Bypass policies` accordées au groupe `admin/déploiement` et refusées aux contributeurs sur `val` et `prod` ; `Force push` refusé à tous
- Test négatif à la création : un développeur ne peut ni pousser, ni créer `val` ou `prod`, ni committer depuis les workspaces VAL et PRD

### Liaison Git / Fabric

- DEV relié à `dev` par un développeur ou un admin ; VAL et PRD reliés à `val` et `prod` par le compte de service (admin du workspace + écriture sur la branche)
- Dans VAL et PRD, Git ne sert qu'à committer ce qui est arrivé par le pipeline de déploiement : aucune édition manuelle d'item, aucune mise à jour depuis une autre source (sauf retour arrière, voir 7)

## 7. Promotion par le pipeline de déploiement Fabric

### Objets et prérequis

- 1 pipeline de déploiement, 3 stages dans l'ordre Développement (DEV) → Test (VAL) → Production (PRD) ; aucune montée de DEV vers PRD, garantie par l'ordre des stages
- Les workspaces sont créés et nommés avant (voir 1), puis assignés à leur stage ; VAL et PRD vides à l'assignation (sinon appariement des items par nom et type : à vérifier)
- Admin du pipeline : groupe `admin/déploiement` uniquement (les développeurs n'y ont pas accès : seul l'opérateur monte les versions)
- Pas de règle de déploiement : la configuration d'environnement est portée par `T6_VL_HRIS` (voir 8), les notebooks n'ont pas de Lakehouse par défaut et les pipelines pointent le workspace courant `[à confirmer]`

### Flux d'une montée de version

1. Branche de travail depuis `dev` ; développement et test (workspace de feature ou DEV)
2. Concluant : PR vers `dev`, merge, push ; mise à jour du workspace DEV depuis la branche `dev`
3. Contrôle : état Git du workspace DEV = synchronisé, aucun changement non commité (le pipeline déploie le contenu du workspace, pas la branche) ; tag de version sur `dev`
4. Pipeline de déploiement : vue de comparaison DEV/VAL, puis déploiement DEV → VAL par le compte de service
5. Workspace VAL : contrôles post-déploiement (ci-dessous), puis commit immédiat du workspace vers `val` (sinon le workspace dérive de sa branche) ; message normalisé (version, référence du changement, opérateur) ; tag de version sur `val`
6. Validation en VAL (tests et run de recette), puis déploiement VAL → PRD par le compte de service
7. Workspace PRD : mêmes contrôles, commit immédiat vers `prod` (même message), tag de version sur `prod`
8. Clôture : même identifiant de version sur les 3 branches, référence du changement mise à jour

### Contrôles après chaque déploiement (VAL puis PRD)

- Tous les items présents, sans erreur
- Jeu de valeurs actif et `env_code` conformes (voir 8)
- Références pipeline → notebooks et sous-pipelines pointées vers les items du workspace cible `[à prouver]`
- Lakehouse `T6_LH_HRIS` à schémas bien créé par le déploiement ; les données ne sont jamais déployées `[à prouver]`
- Planification de l'orchestrateur ni écrasée ni dupliquée (PRD) `[à prouver]`
- Garde ADP : nom du workspace conforme ; accès au coffre toujours valide
- Évolution du modèle de tables : relancer `T6_NB_HRIS_SETUP` (aucune migration automatique ; les tables ne sont jamais déployées)

### Variable library et interrupteurs ADP

- Les interrupteurs ADP du jeu `PRD` se modifient dans DEV (fichier du jeu `PRD`) et montent par le pipeline : un déploiement VAL → PRD écrase la définition de la variable library de PRD `[à valider]`
- Exception d'urgence : voir « Retour arrière d'urgence » en 11

### Retour arrière du code

- Pas de retour arrière natif du pipeline de déploiement
- Revert du dernier commit sur `prod` (ou `val`) par le compte de service, puis mise à jour du workspace depuis Git ; ou redéploiement d'une version antérieure depuis un stage amont qui la détient encore
- Les données ne reviennent pas avec le code (restauration Delta si besoin, historique de 30 jours)

## 8. Configuration par environnement (`T6_VL_HRIS`)

- Le jeu de valeurs actif est un réglage du workspace, ni dans Git ni déployé : à activer et enregistrer dans chaque workspace après le premier déploiement (DEV : base, VAL : `UAT`, PRD : `PRD`) et à relire après chaque déploiement
- Variables qui diffèrent :

  | Variable | DEV (base) | VAL (`UAT`) | PRD (`PRD`) |
  |---|---|---|---|
  | `env_code` | `DEV` | `UAT` | `PRD` |
  | `key_vault_url_adp` | vide | vide | URL du coffre |
  | `bootstrap_run_tests` | `true` | `true` | `false` |

- Valeurs communes, à ne pas changer sans décision : `lakehouse_name`, `key_vault_url`, `ts_base_url`, concurrence 10/10, `business_timezone`, `lock_lease_minutes` (600), `remuneration_enabled`, `adp_base_url`, `insee_api_url`, `adp_max_attempts`, `adp_http_timeout_seconds`, `adp_pause_seconds`
- `adp_read_enabled` et `adp_write_enabled` à `false` partout à la livraison ; modifiés seulement selon 11
- `notify_enabled = false` et `notify_recipients` vide tant que la notification n'est pas validée (voir 12)
- Contrôle manuel dans un notebook jetable : `env_code` relu = environnement attendu (rien dans le code ne vérifie la cohérence entre `env_code` et le nom du workspace)

## 9. Mise en service d'un environnement (à répéter pour DEV, VAL, PRD)

### Objets attendus dans chaque workspace (référence TST_6, 20 items)

- Lakehouse : `T6_LH_HRIS` (à schémas, aucun lakehouse par défaut attaché aux notebooks)
- Variable library : `T6_VL_HRIS`
- Pipelines : `T6_PL_HRIS_ORCHESTRATOR`, `T6_PL_HRIS_BOOTSTRAP`, `T6_PL_HRIS_MAIN`, `T6_PL_HRIS_NOTIFY_MAIL`
- Notebooks quotidiens : `T6_NB_HRIS_LIB`, `_RUN_CONTROL`, `_TS_ACQUIRE`, `_REMUNERATION`, `_TRANSFORM`, `_COMPARE`, `_PROMOTE`, `_PUBLISH_ADP`, `_NOTIFY`
- Notebooks du premier chargement : `T6_NB_HRIS_SETUP`, `_BOOTSTRAP`, `_REFERENCE_ADMIN`, `_REFERENCE_IMPORT`
- Notebook de tests : `T6_NB_HRIS_TESTS`
- Jamais déployés : Function App, Logic App, Warehouse, Eventhouse, Dataflow
- Un item recréé à la main perd son identifiant logique et casse les références : ne jamais recréer un item en erreur

### Étapes

1. **Workspace** : créé et nommé (voir 1), capacité et runtime 1.3 (voir 2), rôles (voir 3), assigné à son stage (voir 7)
2. **Objets** : DEV = objets créés puis commités sur `dev` ; VAL et PRD = déploiement depuis le stage précédent puis commit vers la branche (voir 7)
3. **Jeu de valeurs** : activer et enregistrer, relire `env_code` (voir 8)
4. **Accès au coffre** : test avec l'utilisateur, puis test d'un run lancé par pipeline (sinon erreurs `TS_SECRET_RESOLUTION` ou `SECRET_EMPTY` : corriger les droits, jamais de valeur dans le code)
5. **Tables** : lancer `T6_NB_HRIS_SETUP` seul, `status = OK` (6 schémas `cfg`, `stg`, `ref`, `pub`, `ctl`, `log` ; tables vides sauf `cfg.process`, `ctl.process_lock`, `cfg.ts_remuneration_mapping`)
6. **Codes ADP** : reprise (voir 10)
7. **Premier chargement** : lancer `T6_PL_HRIS_BOOTSTRAP` à la main (DEV et VAL avec tests, ≈ 40 min ; PRD sans tests) ; issue attendue `ENABLE_SCHEDULE` ; aucun verrou orphelin
8. **Publication ADP** : hors PRD, rien à faire (garde `NOT_PUBLISHED_NON_PRD`) ; en PRD, paliers (voir 11)
9. **Planification** de `T6_PL_HRIS_ORCHESTRATOR`, à la fin seulement :
   - tous les jours à 06:00 Paris (`Romance Standard Time`), un seul point d'entrée planifié (orchestrateur OU `T6_PL_HRIS_MAIN`)
   - `enabled = false` dans les fichiers des 3 branches ; activée à la main dans le workspace concerné, jamais committée activée (elle se propagerait aux autres workspaces)
   - PRD : seulement à la bascule (voir 11)

### Exploitation courante

- Requête de diagnostic (annexe A du guide) après chaque run
- Verrou orphelin : `T6_NB_HRIS_RUN_CONTROL` avec `p_mode = FAIL` ; ne jamais supprimer la ligne de verrou
- Publication partielle : `RETRY_PUBLICATION` avec `p_target_run_id` ; résultat incertain : décision manuelle, jamais de renvoi automatique

## 10. Reprise des codes ADP (une fois par environnement)

- 17 CSV de référentiels de PRODUCTION : `classes`, `classification`, `contrat`, `contrat_v2`, `convention_collective`, `cost_center`, `diplome`, `entite`, `location_country`, `nationalite`, `organisationalstructure`, `pays`, `raison_debut_contrat`, `sexe`, `situation_matrimoniale`, `titre`, `work_accident`
- Source : SFTP `/ExportCarriere/Data/Reference/` ou conteneur `files`, dossier `talentsoft/reference`, du compte de stockage du projet (accès en lecture pour la personne qui les récupère)
- Dépôt temporaire dans `Files/reference_import` du Lakehouse, `CHECK`, correction des erreurs, `APPLY` avec `p_change_ref` (référence du changement obligatoire), puis SUPPRESSION des fichiers
- Arbitrage métier du code de situation matrimoniale en double
- Contrôle : 17 tables `cfg.lu_hr_*` remplies

## 11. Spécifique PRD

- Paliers de publication ADP, chacun par une modification du jeu `PRD` faite dans DEV puis montée par le pipeline (voir 7) :
  - palier 0 : interrupteurs à `false` (`NOT_PUBLISHED_DISABLED`), premier chargement réussi
  - palier 1 : `adp_read_enabled = true` (lecture seule, `log.adp_dry_run`), secrets ADP lisibles
  - palier 2 : `adp_read_enabled` et `adp_write_enabled = true`, après non-régression signée et bascule approuvée
- Non-régression en parallèle d'Azure : 10 jours ouvrés consécutifs (fin de mois, embauche, sortie, changement de contrat, changement de correspondance) sans écart inexpliqué
  - run Fabric juste après le run Azure de 02:00
  - comparaison au contenu, sans valeurs personnelles (empreintes, compteurs)
  - accès en lecture aux sorties Azure du jour (extraction, transformation, rejets, rémunération, journal de la Function ADP) pour l'équipe de comparaison
- Bascule, après le dernier run Azure de 02:00 :
  1. arrêt du déclencheur `DailyTrigger` et de l'activité `Azure Function ADP`
  2. palier 2
  3. run `NORMAL` immédiat sous surveillance, republication des salariés modifiés entre les deux lectures
  4. activation de la planification
- Retour arrière de la bascule : désactiver la planification, remettre les interrupteurs à `false`, réactiver `DailyTrigger` et la Function Azure
- Retour arrière d'urgence des interrupteurs : modification directe dans le workspace PRD puis commit vers `prod`, reportée aussitôt dans DEV, sinon le déploiement suivant l'écraserait `[à valider]`
- Procédure de bascule et de retour arrière approuvée et signée

## 12. Notification de fin de run (optionnel, non validée)

- Compte d'envoi = compte de service : propriétaire de la connexion Fabric Office 365 Outlook, à recréer dans chaque workspace (les connexions ne sont pas déployées). Un premier déploiement échoue si la personne qui déploie n'a pas accès à la connexion utilisée : d'où l'intérêt d'un opérateur unique
- Activité Outlook à créer dans le portail, dans `T6_PL_HRIS_NOTIFY_MAIL` (squelette vide), puis commit
- Liste de diffusion renseignée dans `notify_recipients`
- Test de rendu (Outlook web, poste, mobile) et de l'expéditeur réel
- Puis `notify_enabled = true` et planification de `T6_PL_HRIS_MAIN` à la place de l'orchestrateur, après validation de son statut final

## 13. Décisions ouvertes et points à prouver

- Décisions à trancher avant PRD :
  - rétention des données personnelles (11 tables) et rôles OneLake
  - reprise de l'historique des journaux ADP de l'existant (aucun chemin prévu, décision T6-02)
  - dimensionnement de la capacité
  - responsable de la maintenance en production
- À prouver dans Fabric (doc du dépôt) : identité d'exécution des notebooks lancés par pipeline et par planification, statut final de `T6_PL_HRIS_MAIN`, lecture Spark des CSV de `Files`, taille maximale de la sortie d'un notebook
- À lever au premier déploiement DEV → VAL, puis en PRD : les points `[à prouver]` et `[à valider]` des sections 3, 6, 7 et 11

## 14. Recette par environnement (preuves)

- Nom du workspace conforme ; runtime 1.3 ; assigné au bon stage ; branche Git reliée
- Items déployés sans erreur ; Lakehouse à schémas ; aucun lakehouse par défaut attaché
- Jeu de valeurs actif correct, `env_code` relu ; droit de lecture du coffre testé (utilisateur, puis pipeline)
- Aucune planification active au départ ; `T6_NB_HRIS_SETUP` : `status = OK` ; 17 tables de référence remplies, fichiers supprimés
- Premier chargement : `ENABLE_SCHEDULE` ; étapes `ACQUIRE`, `TRANSFORM`, `COMPARE`, `PROMOTE`, `PUBLISH_ADP`, `REMUNERATION` en `SUCCEEDED`
- Garde ADP : `NOT_PUBLISHED_NON_PRD` hors PRD, `NOT_PUBLISHED_DISABLED` en PRD au palier 0
- Rôles d'accès restreints sur les tables à données personnelles
- Droits Git : test négatif réussi ; commit et tag de version présents sur la branche de l'environnement
- PRD : non-régression et bascule signées ; planification activée au bon moment, un seul point d'entrée
