import sys
from pathlib import Path

# Permet `pytest` depuis la racine du depot sans installation du paquet.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
