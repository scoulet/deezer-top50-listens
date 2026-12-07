"""Types et constantes partagés.

TODO (étape 1) : ajouter `StreamRecord` (NamedTuple, plus rapide à instancier qu'un dataclass frozen
sur ~30M de lignes/jour).
"""

# Taille du classement demandé par l'énoncé.
TOP_N = 50

# Fenêtre glissante [J-6, J] = 7 jours.
WINDOW_DAYS = 7

# Nombre de shards utilisateur par défaut. Doit rester identique d'un jour à l'autre
# (écrit dans le manifest `_SUCCESS`) sinon la fusion de la fenêtre est impossible.
# 256 shards => 256 fichiers ouverts + 1, sous la limite usuelle `ulimit -n` (1024).
DEFAULT_SHARDS = 256
