# Design

## Flux

```
listen-YYYYMMDD.log ──(1 seule passe)──► work/daily/YYYYMMDD/
                                           ├── country.tsv            country|song|count   (trié par country, song)
                                           ├── users-shard-000.tsv    user|song|count      (trié par user, song)
                                           ├── ...  (N shards, user_id % N)
                                           └── _SUCCESS               manifest JSON
work/daily/[J-6..J]/ ──(heapq.merge + somme + heap de 50)──► output/country_top50_J.txt
                                                          └► output/user_top50_J.txt
```

## Décisions

| Sujet | Décision | Pourquoi |
|---|---|---|
| Une passe sur le brut | Chaque ligne valide alimente le dict pays et le spill utilisateur | ~30M lignes/jour : ne pas parser deux fois |
| Intermédiaires triés | Fichiers `clé\|song\|count` triés par `(clé, song)` | Fenêtre 7 jours = `heapq.merge` en streaming, RAM O(50) par clé |
| Top-50 | `heapq.nsmallest(50, key=(-count, song_id))` | Départage déterministe en cas d'égalité |
| Shards | `user_id % N`, N=256 par défaut, stocké dans `_SUCCESS` | ~117k lignes/shard/jour (triable en RAM) ; N+1 fichiers ouverts < `ulimit -n` |
| Idempotence | Dossier `YYYYMMDD.partial-<pid>/` renommé à la réussite ; sorties via tmp + `os.replace` | Pas d'état partiel visible ; re-run = sortie identique à l'octet |
| Skip | Jour déjà ingéré si `_SUCCESS` valide et fingerprint source (taille, mtime) inchangé | Re-run sans relire le brut ; `--force` pour recalculer |
| Jours manquants | Tolérant : WARNING et calcul sur les jours dispo ; `--strict` : erreur ; jour J absent : toujours erreur | Comportement explicite |
| Rétention | Après succès, suppression de `daily/<d>` avec `d < J-6` (pattern `YYYYMMDD` strict) ; `--keep-all` pour désactiver | Ne jamais toucher aux logs bruts |
| Ordre des users en sortie | Shard puis `user_id` croissant | Déterministe ; l'énoncé n'impose pas d'ordre |

## Hypothèse à mesurer

Le dict pays du jour (~100 octets par couple `(pays, song)`) tient en RAM. À valider par le test mémoire
(étape 6). Repli si pic > ~600 Mo : spill aussi par shard pour les pays.

## Formats

`_SUCCESS` (JSON) : `{"date", "n_shards", "valid_lines", "invalid_lines", "source_size", "source_mtime_ns"}`.
Sorties : `country|sng1:n1,sng2:n2,...` et `user_id|sng1:n1,...` (50 entrées max, count décroissant, song_id croissant en cas d'égalité).
