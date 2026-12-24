name: Update VOD Predictions
on:
  schedule:
    - cron: '17 2 * * *' # Tous les jours à 2h17 UTC (pas à l'heure pile : GitHub est moins chargé)
  workflow_dispatch: # Permet de le lancer manuellement avec un bouton

permissions:
  contents: write # Droit d'enregistrer le nouveau fichier

concurrency:
  group: update-vod # Jamais deux mises à jour en même temps

jobs:
  update-data:
    runs-on: ubuntu-latest
    timeout-minutes: 20
    steps:
      - name: Checkout repository
        uses: actions/checkout@v7
      - name: Setup Node.js
        uses: actions/setup-node@v7
        with:
          node-version: '24'
      - name: Run VOD Script
        run: node scripts/update-vod.js
      - name: Commit and Push changes
        run: |
          git config --global user.name 'github-actions[bot]'
          git config --global user.email 'github-actions[bot]@users.noreply.github.com'
          git add data/plex-upcoming.json
          if git diff --staged --quiet; then
            echo "Rien de nouveau aujourd'hui."
            exit 0
          fi
          git commit -m "🤖 Auto-update VOD predictions"
          git pull --rebase
          git push
