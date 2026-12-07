# deezer-top50-listens

Implémentation de la partie 1 du test technique Deezer : calcul des chansons les plus écoutées par
pays, et en complément par utilisateur, sur une fenêtre glissante de sept jours `[J-6, J]`.

Le projet utilise uniquement la bibliothèque standard en exécution, cible Python 3.9+ et est conçu
pour traiter environ 30 millions de lignes quotidiennes sous 1 Go de RAM. Les lignes corrompues sont
comptées puis ignorées.

## Démarrage rapide

```bash
make setup
```

Placez les logs dans `data/` avec le nom strict `listen-YYYYMMDD.log`, puis lancez :

```bash
.venv/bin/python -m deezer_top50 \
  --date 20211201 \
  --input-dir data \
  --work-dir work \
  --output-dir output
```

Le mode strict échoue si l’un des sept jours est absent :

```bash
.venv/bin/python -m deezer_top50 --date 20211201 --strict
```

## Interface

```text
--date YYYYMMDD     date J de la fenêtre
--input-dir PATH    répertoire des logs bruts ; défaut : data
--work-dir PATH     intermédiaires quotidiens ; défaut : work
--output-dir PATH   sorties finales ; défaut : output
--shards N          nombre de shards utilisateurs ; défaut : 256
--top-n N           taille du classement ; défaut : 50
--strict            exige les sept agrégats quotidiens
--force             recalcule les jours même si la source est inchangée
--keep-all          désactive la suppression des jours antérieurs à J-6
--skip-users        ne produit que le classement pays
```

Les sorties conservent les noms contractuels `country_top50_YYYYMMDD.txt` et
`user_top50_YYYYMMDD.txt`, même si `--top-n` est personnalisé.

## Entrée et sorties

Une ligne brute contient exactement trois champs :

```text
sng_id|user_id|country
```

Les deux identifiants doivent être des entiers décimaux ASCII strictement positifs. Le pays doit être
composé de deux lettres ASCII majuscules. Exemple valide :

```text
12345|987|FR
```

Les sorties ont les formats suivants :

```text
country|sng1:n1,sng2:n2,...
user_id|sng1:n1,sng2:n2,...
```

Les chansons sont ordonnées par nombre d’écoutes décroissant, puis par identifiant croissant.

## Architecture

```text
listen-YYYYMMDD.log
        |
        | parsing + une seule passe
        v
work/daily/YYYYMMDD.partial-<pid>/
        |-- country.tsv
        |-- users-shard-000.tsv
        |-- users-shard-001.tsv
        |-- ...
        `-- _SUCCESS
        |
        | publication atomique
        v
work/daily/YYYYMMDD/
        |
        | heapq.merge des fichiers déjà triés
        v
flux (clé, chanson, somme [J-6, J])
        |
        | Top-N par clé
        v
output/country_top50_YYYYMMDD.txt
output/user_top50_YYYYMMDD.txt
```

### Ingestion quotidienne

Chaque ligne valide alimente simultanément :

- un dictionnaire `(pays, chanson) -> count` conservé en mémoire ;
- un fichier temporaire de shard, choisi avec `user_id % N`.

Le log brut n’est lu qu’une fois. Les shards utilisateurs sont ensuite traités un par un : comptage,
tri par `(user_id, song_id)`, écriture de `users-shard-XXX.tsv`, puis suppression du spill temporaire.

Le dossier de résultat est créé comme frère du dossier final et n’est renommé qu’une fois tous les
fichiers, dont `_SUCCESS`, terminés.

### Fenêtre glissante

Les fichiers quotidiens sont déjà triés. `heapq.merge` fusionne leurs flux et les doublons
`(clé, chanson)` sont additionnés sans charger les sept jours en mémoire. Les shards utilisateurs sont
fusionnés séparément dans le même ordre, ce qui maintient une mémoire bornée.

### Top-N

Pour chaque pays ou utilisateur, `heapq.nsmallest` conserve uniquement les `N` meilleurs éléments,
avec la clé `(-count, song_id)`. La valeur par défaut du contrat est 50.

## Complexité mémoire

| Phase | Mémoire principale |
|---|---|
| Parsing | O(1) par ligne |
| Agrégats pays du jour | O(nombre de couples pays/chanson distincts) |
| Agrégation d’un shard utilisateur | O(nombre de couples utilisateur/chanson du shard courant) |
| Fusion de sept jours | O(nombre de fichiers fusionnés), actuellement au plus 7 éléments de heap par flux |
| Top-N d’une clé | O(N), N = 50 par défaut |

Les utilisateurs ne sont pas tous comptés en mémoire simultanément. L’hypothèse restante est que
l’ensemble des couples pays/chanson du jour tient dans le budget mémoire.

## Idempotence, reprise et sécurité des écritures

Chaque sortie de fichier est écrite dans un temporaire voisin, synchronisée avec `fsync`, puis publiée
par `os.replace`. Les lecteurs voient donc l’ancienne version complète ou la nouvelle version
complète, jamais un fichier final tronqué.

Un jour ingéré possède un manifeste `_SUCCESS` contenant la date, le nombre de shards, les compteurs
de lignes et l’empreinte du log source. Si la taille et le `mtime_ns` de la source sont inchangés, le
jour est ignoré. Le recalcul reste disponible avec `--force`.

En cas d’échec, le staging est supprimé et un résultat précédent peut être restauré. Les deux sorties
finales sont déterministes, y compris l’ordre des shards et le départage des égalités.

## Jours manquants et rétention

Par défaut, un jour manquant autre que J produit un avertissement et le calcul utilise les jours
complets disponibles. L’absence de J est toujours une erreur. Avec `--strict`, toute absence dans la
fenêtre est une erreur.

Les shards doivent être identiques entre les jours. Après un calcul réussi, la rétention supprime les
répertoires strictement antérieurs à J-6. `--keep-all` la désactive. Les logs bruts ne sont jamais
supprimés ni modifiés.

## Tests et benchmark

```bash
make check                         # Ruff + mypy strict + tests rapides
make test-slow                     # test mémoire sur le sample réel
RUN_DIR=/tmp/deezer-bench \
  scripts/bench.sh                 # sample + synthétique 30 M par défaut
```

Le benchmark utilise `/usr/bin/time -l` sur macOS et `/usr/bin/time -v` sur Linux. Le volume
synthétique peut être réduit avec `SYNTHETIC_LINES` pour un essai rapide.

## Mesures sur le sample fourni

Mesures réalisées localement sur le fichier de 1 999 998 lignes fourni dans `data/` :

- 1 999 956 lignes valides ;
- 42 lignes invalides ;
- ingestion avec 256 shards ;
- RSS maximal Python : 216 367 104 octets, soit environ 206,3 MiB ;
- exécution `/usr/bin/time` observée : 6,45 s et environ 338 152 lignes/s ;
- RSS maximal rapporté dans ce benchmark : 217 481 216 octets.

Le benchmark synthétique de 30 millions de lignes est préparé, mais n’a pas été exécuté lors de cette
implémentation. Aucun chiffre n’est donc avancé pour ce volume.

## Choix et alternatives écartées

- Pas de dépendance runtime : parsing, JSON, trie externe, heap et I/O atomique restent dans la
  bibliothèque standard.
- Pas de base locale ou d’index : l’accès séquentiel et les fichiers triés suffisent au calcul demandé.
- Pas de double lecture du log : le parsing alimente les pays et les utilisateurs dans la même passe.
- Pas de comptage global des utilisateurs en RAM : les spills et shards bornent cette phase.
- Une fonction dédiée n’encapsule pas chaque incrément dans le hot path, afin d’éviter des millions
  d’appels Python supplémentaires par jour.

## Limites et pistes

- L’agrégation pays reste en mémoire. Sur le sample mesuré elle respecte largement le budget, mais une
  distribution réelle plus diverse peut créer davantage de couples pays/chanson. Si une mesure dépasse
  le seuil de sécurité prévu autour de 600 MiB, une évolution naturelle consiste à spiller aussi les
  pays, puis à agréger chaque shard séquentiellement.
- Le calcul utilisateur est séquentiel par shard. Un traitement multiprocessing limité pourrait
  accélérer plusieurs shards indépendants, au prix d’une gestion plus complexe des ressources.
- Le fingerprint source repose sur taille + `mtime_ns`. Il détecte les changements usuels sans relire
  le log, mais ne remplace pas un hash cryptographique en cas de modification conservant ces deux
  valeurs.
- La rétention concerne les intermédiaires quotidiens, pas les outputs déjà produits.
- Une future étape dédiée pourra enrichir les logs structurés, la progression, les métriques et les
  corrélations d’exécution sans mélanger ces préoccupations avec le pipeline actuel.
- `models.py` reste volontairement simple tant que les types partagés sont peu nombreux. Si le projet
  devient un système plus large avec plusieurs modèles de stream, de manifeste, de fenêtre ou de
  configuration, il pourra devenir un package `models/` avec des modules tels que `stream.py`,
  `manifest.py` et `window.py`. Les types internes à un seul sous-système, comme `WindowDayMeta`,
  resteront de préférence proches de l’algorithme qui les utilise.

## Arborescence

```text
deezer_top50/
├── cli.py       parsing de la commande
├── daily.py     ingestion quotidienne
├── dates.py     dates et fenêtre
├── fsutil.py    staging et écritures atomiques
├── layout.py    chemins purs
├── models.py    types partagés
├── outputs.py   formats de sortie
├── parsing.py   validation des lignes brutes
├── pipeline.py  orchestration
├── topn.py      sélection Top-N streaming
└── window.py    fusion de la fenêtre
scripts/
├── bench.sh
└── gen_synthetic.py
tests/
```

Voir [docs/DESIGN.md](docs/DESIGN.md) pour les décisions détaillées et
[docs/PLAN.md](docs/PLAN.md) pour le découpage en étapes.
