# Design

## Flux

```text
listen-YYYYMMDD.log
        |  une seule passe
        v
work/daily/YYYYMMDD.partial-<pid>/
  |-- country.tsv                    country|song|count, trié
  |-- users-shard-000.tsv            user|song|count, trié
  |-- ...
  `-- _SUCCESS                       manifeste JSON
        |  renommage du dossier
        v
work/daily/YYYYMMDD/
        |  heapq.merge + somme des doublons
        v
flux [J-6, J] : (clé, chanson, count)
        |  heapq.nsmallest(N)
        v
output/country_top50_YYYYMMDD.txt
output/user_top50_YYYYMMDD.txt
```

## Décisions

| Sujet | Décision | Pourquoi |
|---|---|---|
| Une passe sur le brut | Chaque ligne valide alimente les agrégats pays et le spill utilisateur | Éviter de parser deux fois environ 30 M de lignes/jour |
| Intermédiaires triés | Fichiers `clé\|song\|count` triés par `(clé, chanson)` | Fusion streaming entre sept jours avec `heapq.merge` |
| Top-N | `heapq.nsmallest(N, key=(-count, song_id))`, N = 50 par défaut | Départage déterministe et mémoire O(N) par clé |
| Shards | `user_id % N`, N = 256 par défaut | Aggrégation utilisateur shard par shard et mémoire bornée |
| Cohérence | `n_shards` est écrit dans `_SUCCESS` et vérifié dans la fenêtre | Ne jamais fusionner des répartitions incompatibles |
| Idempotence | Staging frère du final, puis renommage ; sorties via temporaire + `os.replace` | Aucun état final partiel et re-run identique à l’octet |
| Durabilité | `flush()` et `fsync()` avant publication | Réduire le risque de sortie incomplète après panne |
| Skip | Fingerprint source par `(taille, mtime_ns)` dans `_SUCCESS` | Éviter de relire un log déjà ingéré et inchangé |
| Force | `--force` recalcule le résultat même si le fingerprint correspond | Recalcul explicite et réversible |
| Jours manquants | Avertissement sauf pour J ; `--strict` exige les sept jours | Tolérance opérationnelle sans masquer l’absence du jour cible |
| Rétention | Suppression strictement antérieure à J-6 après succès | Conserver la fenêtre utile sans toucher aux logs bruts |
| Ordre users | Shard, puis `user_id` croissant | Sortie déterministe |
| Corrupteurs | Les lignes brutes invalides sont comptées et ignorées | Les erreurs de parsing ne rendent pas tout le fichier inutilisable |

## Format des agrégats quotidiens

`country.tsv` contient une ligne par couple :

```text
country|song_id|count
```

`users-shard-XXX.tsv` contient une ligne par couple :

```text
user_id|song_id|count
```

Les deux formats sont triés. Les buckets utilisateur temporaires contiennent des événements non
agrégés et sont supprimés après la création de leur shard.

## Manifeste `_SUCCESS`

```json
{
  "date": "YYYYMMDD",
  "n_shards": 256,
  "valid_lines": 1999956,
  "invalid_lines": 42,
  "source_size": 123456,
  "source_mtime_ns": 123456789
}
```

Sa présence dans le répertoire final signifie que tous les agrégats attendus ont été produits. Un
manifeste illisible ou incohérent ne donne pas lieu à un skip.

## Formats de sortie

```text
country|sng1:n1,sng2:n2,...
user_id|sng1:n1,sng2:n2,...
```

Au plus `N` chansons sont émises par clé, 50 par défaut. Leur ordre est décroissant sur le count, puis
croissant sur `song_id`.

## Complexité mémoire

- Parsing : O(1) par ligne.
- Pays du jour : O(couples pays/chanson distincts).
- Utilisateurs : O(couples utilisateur/chanson) dans le shard courant seulement.
- Fusion : O(fichiers ouverts), soit au plus sept lignes actives par flux dans la fenêtre courante.
- Top-N : O(N) par clé.

## Hypothèse pays et résultat mesuré

L’implémentation part de l’hypothèse que les couples pays/chanson du jour tiennent en RAM. Cette
hypothèse est mesurée par un test lent sur le sample réel dans un sous-processus isolé.

Résultat observé sur 1 999 998 lignes, avec 256 shards :

- 1 999 956 valides et 42 invalides ;
- RSS maximal `ru_maxrss` : 216 367 104 octets, environ 206,3 MiB ;
- seuil du test mémoire : 800 MiB ;
- exécution benchmark observée : 6,45 s, environ 338 152 lignes/s ;
- RSS maximal rapporté par `/usr/bin/time` : 217 481 216 octets.

Ces résultats ne préjugent pas d’une distribution réelle plus diverse. Le repli prévu est de spiller
les couples pays dans des shards, puis d’agréger, trier et fusionner chaque shard séquentiellement
comme pour les utilisateurs. Le seuil de décision conservateur proposé est environ 600 MiB pour
laisser de la marge au plafond de 1 Go.

Le benchmark de 30 M de lignes synthétiques est scripté mais n’a pas été exécuté dans cette
implémentation ; aucun résultat chiffré n’est supposé pour ce volume.

## Alternativement écarté

Une lecture naïve globale avec `Counter` pour les utilisateurs nécessiterait trop de mémoire. Une
seconde passe du brut réduirait peut-être le pic, mais augmenterait fortement le coût I/O sur environ
30 M de lignes par jour. Le spill utilisateur en une passe est donc retenu.

Une fonction appelée pour chaque incrément de compteur ajouterait des appels Python dans le hot path.
L’incrément reste inline tant qu’aucune seconde stratégie réellement interchangeable n’est requise.

## Évolutions possibles

- spill pays si la cardinalité ou le pic RSS réel l’exige ;
- multiprocessing borné par shard utilisateur ;
- fingerprint plus fort par hash, si le coût de hachage est acceptable ;
- configuration avancée des logs, métriques de progression et corrélation des exécutions dans une
  étape distincte de l’algorithme métier.
