# Contexte pour les agents de code

Test technique Deezer, Partie 1. Python 3.9+ **standard pur** (aucune dépendance runtime), RAM < 1 Go,
~30M lignes/jour au format `sng_id|user_id|country` (lignes corrompues à ignorer), fenêtre glissante [J-6, J].
Sorties : `country_top50_YYYYMMDD.txt` (must) et `user_top50_YYYYMMDD.txt` (nice).

Principes : code modulaire, typé (mypy strict), erreurs explicites (exceptions dédiées, jamais de
`except: pass`), logs via `logging`, écritures atomiques (tmp + `os.replace`), déterminisme,
commentaires qui expliquent le POURQUOI (RAM, perf, idempotence), pas de sur-ingénierie.
Les tests pytest s'écrivent avec le code.

Design et plan : [docs/DESIGN.md](docs/DESIGN.md), [docs/PLAN.md](docs/PLAN.md).
Avant de committer : `make check`.
Ne modifie que les fichiers de l'étape en cours.
