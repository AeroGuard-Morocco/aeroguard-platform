# Diagnostic Professional Edition

- À conserver — Streamlit 1.53.1, Plotly, requêtes par mode et temps, séparation des bases, manifeste Gold, comparaison ML sur cohorte commune et contrôles AppTest. Le module legacy_m3_app reste une archive de la filière historique.
- Défauts confirmés — app.py monolithique, projections Mongo complètes, aucun état spécifique pour un flux retardé, filtres limités et rapports techniques bruts. Les tests dépendent de deux radios et de la première table. model_variant décrit Isolation Forest et ne prouve pas la variante de régression. flush seul ne relève pas toutes les erreurs de livraison.
- Priorités — isoler les requêtes, distinguer état technique et temps des événements, rendre les alertes explicables et préserver les contrôles existants. Développer sept pages, un suivi de la fraîcheur par topic, une comparaison exacte à horizon et des exports filtrés.
- Impact — thème Streamlit dans les deux images, tests AppTest, scripts de supervision et de vérification, producteurs, scoring, MongoDB, configuration Flink et Compose. Pas de nouvelle bibliothèque UI. Aucun AGENTS.md trouvé.
- Référence avant refonte — dashboard Docker, 17 avions REPLAY, cinq réexécutions à chaud après ouverture de la page, moyenne AppTest 263,73 ms hors navigateur.
