# AeroGuard Morocco — GitHub Projects : creation du tableau

Ce kit est prepare pour reutiliser le projet d'organisation **AeroGuard-Morocco / Project #5** (lien precedemment partage). Il n'a pas ete execute sur GitHub : il faut disposer des autorisations de votre compte pour ecrire sur le projet.

## Prerequis

1. Installer GitHub CLI sur Windows, via `winget install --id GitHub.cli -e` (si ce n'est pas deja fait).
2. Ouvrir un nouveau PowerShell, puis `gh auth login` (GitHub.com, HTTPS, connexion navigateur).
3. Autoriser l'acces Projects : `gh auth refresh -s project` ; verifier avec `gh auth status`.
4. Votre compte doit pouvoir creer des issues dans `AeroGuard-Morocco/aeroguard-platform` et modifier le Project #5.

## Utilisation

Placez `setup_aeroguard_project.ps1` et `aeroguard_backlog.csv` dans le meme dossier, par exemple `D:\aeroguard-platform\scripts`.

```powershell
cd D:\aeroguard-platform\scripts
.\setup_aeroguard_project.ps1
# Lecture seule : apercu des taches
.\setup_aeroguard_project.ps1 -Apply
# Ecriture sur votre vrai depot et votre vrai tableau GitHub
```

Le script : cree 26 issues avec criteres d'acceptation, reutilise les issues portant exactement le meme titre, lie chaque issue au Project #5 et configure 4 champs : Priority, Workstream, Owner Role, Sprint. Il ne reinitialise pas les statuts de travail saisis manuellement.

## Configurer les vues dans l'interface GitHub

Lien : https://github.com/orgs/AeroGuard-Morocco/projects/5/views/2

1. **Board - Execution** : `New view` > `Board` ; colonnes par `Status`. Ajouter manuellement les options `Backlog`, `Todo`, `In Progress`, `In Review`, `Blocked`, `Done` dans le champ Status si necessaire.
2. **Backlog - Priorites** : vue `Table`, trier par `Priority`; afficher Title, Status, Priority, Owner Role, Workstream, Sprint, Assignees.
3. **Roadmap - Sprints** : vue `Roadmap`, ajouter des dates ou un champ `Iteration` dans l'UI si la timeline doit afficher de vraies periodes.
4. **Risques P0** : vue `Table` avec filtre `Priority:P0 -status:Done` (adaptez aux noms des champs).
5. **M1 / M2 / M3** : vues filtrees par Owner Role ou `Assignees` une fois les vrais comptes attribues.

## Regles d'equipe

- **M1** : collecte ADS-B et Open-Meteo, Airflow, EC2, GitHub Actions.
- **M2** : Kafka, Flink, MongoDB, Spark et Iceberg.
- **M3** : ML, evaluation, dashboard Streamlit.
- **Equipe** : integration E2E, securite, soutenance.

Chaque issue doit contenir : resultat attendu, criteres d'acceptation, lien de PR, preuve de test. Le statut passe a `Done` uniquement apres verification. Ne considerez jamais `LIVE` comme valide sur la seule base de conteneurs actifs : il faut au moins une observation aerienne reelle et recente dans MongoDB et Streamlit.

## Depannage

- `gh: command not found` : installer la CLI GitHub.
- `GraphQL: Resource not accessible` / scope : `gh auth refresh -s project` et verifier les droits d'organisation.
- Le Project #5 n'existe pas / acces refuse : `gh project list --owner AeroGuard-Morocco` ; creer un nouveau tableau avec `gh project create --owner AeroGuard-Morocco --title "AeroGuard — Production Roadmap"`, puis utiliser son numero via `-ProjectNumber N`.
- Si `Priority` existe avec d'autres options, modifiez-le dans le navigateur, puis relancez; le script ne remplace pas les champs existants.
- Si les issues equivalentes sont deja presentes sous d'autres titres, fusionnez/dedoublonnez manuellement avant d'executer `-Apply`.

Sources : https://docs.github.com/en/issues/planning-and-tracking-with-projects/learning-about-projects/quickstart-for-projects ; https://cli.github.com/manual/gh_project
