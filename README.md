# deezer-top50-listens

Partie 1 du test technique Data Engineer Deezer : Top-50 des chansons par pays (et par utilisateur) sur
une fenêtre glissante de 7 jours `[J-6, J]`, en Python 3 standard, RAM < 1 Go.

> README provisoire : sera rédigé à l'étape 7 (voir [docs/PLAN.md](docs/PLAN.md)).

## Démarrage rapide

```bash
make setup        # .venv + outils de dev (pytest, ruff, mypy)
make check        # lint + typage + tests
```

## Documentation

- [docs/PLAN.md](docs/PLAN.md) : plan d'implémentation en 7 étapes et prompts associés
- [docs/DESIGN.md](docs/DESIGN.md) : décisions de design et formats de fichiers
