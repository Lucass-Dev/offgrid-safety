"""Ajoute (une seule fois) les services Kafka / producteur / consommateur à docker-compose.yml."""
import sys
from pathlib import Path

compose = Path(sys.argv[1] if len(sys.argv) > 1 else "docker-compose.yml")
block = (Path(__file__).parent / "compose-services.yml").read_text()
text = compose.read_text()
if "sat-producer:" in text:
    print("déjà présent : rien à faire")
    sys.exit(0)
marker = "\nvolumes:\n"
if marker not in text:
    sys.exit("section « volumes: » introuvable dans " + str(compose))
head, tail = text.split(marker, 1)
compose.write_text(head.rstrip("\n") + "\n\n" + block.rstrip("\n") + "\n" + marker + tail)
print("services kafka, sat-producer, sat-consumer ajoutés à", compose)
