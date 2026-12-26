# Installer le patch CI/CD dans le clone AeroGuard existant (PowerShell)

**Avertissement :** le patch est une livraison reconstruite depuis l'archive
`aeroguard-platform-main (1).zip` du 24/12/2026, pas un `git pull` de votre
branche actuelle. Si vos collegues ont change les memes fichiers, comparez les
versions avant de remplacer les leurs. Ne jamais supprimer `data/`.

## 1. Faire une sauvegarde du code et synchroniser

```powershell
cd D:\aeroguard-platform
git status
git fetch origin
```

S'il existe des modifications locales, sauvegardez-les d'abord dans un commit
sur une branche ou dans une copie du repertoire. Ne pas ecraser du code non
sauvegarde. Ensuite :

```powershell
git switch -c feat/ci-cd-aeroguard
```

## 2. Copier les fichiers du patch

Remplacer le chemin du ZIP par son emplacement reel :

```powershell
Expand-Archive -Path "$env:USERPROFILE\Downloads\AeroGuard_Patch_CICD_GitHub_Actions.zip" `
  -DestinationPath "D:\aeroguard-platform" -Force
```

Ce patch contient uniquement les fichiers nouveaux ou modifies par rapport au
ZIP du 24/12/2026 ; il ne contient pas les trois datasets Git LFS.

## 3. Verifier et tester avant commit

```powershell
git status
git diff --stat
python -m scripts.check_ci_contract
python -m pytest -q tests/test_iceberg_new_pipeline.py tests/test_pipeline_orchestration.py tests/test_demo_fixtures.py
docker compose -f docker-compose.demo.yml up -d --build
```

Ouvrir <http://localhost:8501> : module Carte, mode `demo`. Les points
visibles sont SYNTHETIQUES, pas les API.

## 4. Publier une PR et lancer les Actions

```powershell
git add -A
git status
git commit -m "feat: complete Iceberg Flink Airflow and GitHub Actions deployment"
git push -u origin feat/ci-cd-aeroguard
```

**Important :** inspectez soigneusement `git status` avant commit et
n'ajoutez jamais vos `.env`, secrets ou archives brutes sans droits.
Les fichiers LFS deja suivis ne doivent pas etre modifies par ce patch.

Creez une Pull Request vers `main` ; apres CI verte, fusionnez-la.
Consultez ensuite `docs/DEPLOIEMENT_GITHUB_ACTIONS.md` pour publier GHCR et
executer `deploy-demo.yml` manuellement avec les secrets VPS.
