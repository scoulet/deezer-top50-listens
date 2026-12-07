# Plan d'implémentation (7 étapes)

Contexte commun : voir [../AGENTS.md](../AGENTS.md) et [DESIGN.md](DESIGN.md). Scripts d'origine : [starter_scripts.md](starter_scripts.md).
Statut : **squelette fait** (pyproject, Makefile, `.gitignore`, stubs `models.py`/`__main__.py`, smoke test).
Un commit par étape, `make check` vert avant chaque commit.

Arborescence cible :

```
deezer_top50/  cli.py models.py parsing.py dates.py fsutil.py layout.py daily.py window.py topn.py outputs.py pipeline.py
tests/         test_parsing test_dates test_fsutil test_daily test_window test_topn
               test_pipeline_integration test_idempotence test_memory(slow)
scripts/       gen_synthetic.py bench.sh
```

## Prompt commun (à coller au début de chaque étape)

```
Contexte : test technique Deezer Partie 1. Lis AGENTS.md, docs/DESIGN.md et docs/starter_scripts.md.
Python 3.9+ standard pur, RAM < 1 Go, ~30M lignes/jour `sng_id|user_id|country` (corrompues à ignorer),
fenêtre [J-6, J]. Code typé (mypy strict), erreurs explicites, logging, écritures atomiques,
commentaires qui expliquent le POURQUOI, tests pytest écrits avec le code.
Ne modifie que les fichiers listés dans l'étape. Termine par `make check`.
```

## Étape 1 : parsing et dates
Fichiers : `models.py` (ajout `StreamRecord` NamedTuple), `parsing.py`, `dates.py`, `tests/test_parsing.py`, `tests/test_dates.py`.
Attention : définition de « corrompue » (ASCII, chiffres, > 0, pays 2 majuscules) ; **le sample doit donner exactement 42 invalides sur 1 999 998** (sinon analyser les types de corruption) ; un seul `split`, un seul `int()` par champ ; regex stricte `listen-(\d{8})\.log` + validation calendaire ; `window_dates(j)` renvoie `[J-6..J]` croissant.
```
ÉTAPE 1. Crée parsing.py (validate_values, parse_values -> StreamRecord|None) et dates.py (parse_log_date regex stricte
`listen-(\d{8})\.log` + validité calendaire, window_dates(j) -> 7 dates croissantes) à partir de docs/starter_scripts.md.
Ajoute StreamRecord (NamedTuple) dans models.py. Tests : champ en trop/en moins, vide, 0, négatif, 12a, unicode, pays minuscule/3 lettres,
ligne tronquée, \r\n ; dates : passage de mois/année, 29 février, date invalide.
```

## Étape 2 : layout disque et écriture sûre
Fichiers : `fsutil.py`, `layout.py`, `tests/test_fsutil.py`.
Attention : `atomic_write` (tmp + flush + fsync + `os.replace`), `staging_dir` sœur du dossier final (même filesystem), `cleanup_stale_partials`, tous les chemins dans `layout.py`.
```
ÉTAPE 2. fsutil.py : atomic_write (context manager), staging_dir (renomme si succès, supprime si exception), cleanup_stale_partials.
layout.py : fonctions pures de chemins (daily_dir, country_file, user_shard_file, success_marker, output paths).
Tests : crash simulé sans fichier final ni tmp résiduel, re-run qui écrase, nettoyage des .partial.
```

## Étape 3 : ingestion journalière
Fichiers : `daily.py`, `tests/test_daily.py`, `scripts/gen_synthetic.py`.
Attention : 1 seule passe (dict pays + spill `user|song` dans le bucket `user % N`) ; puis, bucket par bucket, comptage, tri, écriture `users-shard-XXX.tsv`, suppression du bucket ; `country.tsv` trié ; `_SUCCESS` (voir DESIGN) ; skip si déjà fait et source inchangée, `force` ; N dans [1, 1024] ; logs lues/valides/invalides/débit ; `errors="replace"` commenté.
```
ÉTAPE 3. ingest_day(log_path, work_dir, date, shards, force=False) selon docs/DESIGN.md. Ajoute scripts/gen_synthetic.py
(Zipf, corrompues, --seed, écriture en streaming). Tests : jeu jouet avec résultat calculé à la main, corrompues, fichier vide, 1 user,
N=1 et N=7, skip au 2e run, recalcul si source modifiée, buckets nettoyés.
```

## Étape 4 : fenêtre glissante, jours manquants, rétention
Fichiers : `window.py`, `tests/test_window.py`.
Attention : `available_days` via `_SUCCESS` ; `MissingDaysError` (strict) / WARNING (tolérant) ; jour J absent = erreur ; `ShardMismatchError` ; `merge_sum` = `heapq.merge` + `groupby` en streaming ; `cleanup_old_days` strictement `< J-6`, pattern `YYYYMMDD`, jamais le brut.
```
ÉTAPE 4. window.py : available_days, vérif n_shards cohérent, merge_sum(paths), country_stream(work, j), user_shard_streams(work, j),
cleanup_old_days. Tests sur mini fichiers triés : fenêtre complète, 1 à 3 jours manquants, J manquant, n_shards différents,
passage de mois, rétention sans effet de bord.
```

## Étape 5 : Top-50, sorties, pipeline, CLI
Fichiers : `topn.py`, `outputs.py`, `pipeline.py`, `cli.py`, `__main__.py`, `tests/test_topn.py`.
Attention : `top_n_per_key` sur flux trié par clé, `heapq.nsmallest(n, key=(-count, song_id))` ; pays produit en premier (must), users ensuite (`--skip-users`) ; `pipeline.run` ingère les jours de la fenêtre dont le log existe mais pas l'intermédiaire ; codes de sortie non nuls sur erreurs métier.
```
ÉTAPE 5. topn.py, outputs.py (formats exacts, écriture atomique), pipeline.run(date, config), cli.py/__main__.py
(--date --input-dir --work-dir --output-dir --shards --strict --force --keep-all --skip-users). Tests topn : égalités, <50, =50, frontière à 51.
```

## Étape 6 : intégration, idempotence, mémoire
Fichiers : `tests/test_pipeline_integration.py`, `tests/test_idempotence.py`, `tests/test_memory.py`, `scripts/bench.sh`, `tests/conftest.py`.
Attention : oracle naïf `Counter` (tests uniquement), J+1 exclut J-6, 2 runs = hash identiques, 2e run sans le log brut, crash simulé puis reprise, mémoire en subprocess via `ru_maxrss` (Linux Ko / macOS octets), seuil 800 Mo, test sur le sample réel (skip si absent).
```
ÉTAPE 6. Écris les tests décrits ci-dessus + scripts/bench.sh (/usr/bin/time -v sur sample et 30M synthétiques).
```

## Étape 7 : README et finition
Fichiers : `README.md`, `docs/DESIGN.md`, nettoyage ruff/mypy.
Contenu README : énoncé, architecture (schéma ASCII), arborescence, choix et alternatives écartées, complexité mémoire par phase, lancement, tests, idempotence/jours manquants/rétention, **résultats mesurés** séparés des hypothèses, limites et pistes (multiprocessing par shard, etc.).
```
ÉTAPE 7. Rédige le README complet et complète docs/DESIGN.md. Passe `make check`. Ton factuel, aucun chiffre non mesuré.
```
