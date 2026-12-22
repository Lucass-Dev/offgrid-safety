"""
Petit serveur du site Beacon (bibliothèque standard uniquement).

    /                 index.html
    /api/runs         runs disponibles, le plus récent d'abord : ["20261222T070000Z", ...]
    /api/runs/<run>   un run, écrit par la tâche Airflow export_site dans usage/web/runs/ (HDFS)

Les données viennent directement du data lake : après chaque run du DAG, le site est à jour.
"""
import json
import os
import re
import urllib.error
import urllib.request
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer

HDFS = os.getenv("HDFS_NAMENODE_HTTP", "http://namenode:9870").rstrip("/")
BASE = os.getenv("HDFS_BASE", "/datalake").rstrip("/") + "/usage/web/runs"
RUN = re.compile(r"^\d{8}T\d{6}Z$")


def webhdfs(path: str, op: str) -> bytes:
    with urllib.request.urlopen(f"{HDFS}/webhdfs/v1{path}?op={op}&user.name=root", timeout=20) as r:
        return r.read()


def list_runs() -> list[str]:
    try:
        files = json.loads(webhdfs(BASE, "LISTSTATUS"))["FileStatuses"]["FileStatus"]
    except urllib.error.HTTPError as e:
        if e.code == 404:                      # aucun run exporté pour l'instant
            return []
        raise
    runs = [f["pathSuffix"][:-5] for f in files if f["pathSuffix"].endswith(".json")]
    return sorted((r for r in runs if RUN.match(r)), reverse=True)


class Handler(SimpleHTTPRequestHandler):
    def do_GET(self):
        path = self.path.split("?")[0]
        if path == "/api/runs":
            return self.api(lambda: json.dumps(list_runs()).encode())
        if path.startswith("/api/runs/"):
            run = path.rsplit("/", 1)[1]
            if not RUN.match(run):
                return self.send_error(404)
            return self.api(lambda: webhdfs(f"{BASE}/{run}.json", "OPEN"))
        if path not in ("/", "/index.html"):   # rien d'autre n'est exposé
            return self.send_error(404)
        self.path = "/index.html"
        super().do_GET()

    def api(self, fn):
        try:
            body, code = fn(), 200
        except urllib.error.HTTPError as e:
            body, code = b'{"erreur":"run introuvable"}', 404 if e.code == 404 else 502
        except (OSError, ValueError, KeyError):
            body, code = b'{"erreur":"HDFS injoignable"}', 502
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def end_headers(self):
        self.send_header("Cache-Control", "no-cache")
        super().end_headers()


if __name__ == "__main__":
    port = int(os.getenv("PORT", "8088"))
    print(f"site Beacon : http://localhost:{port}")
    ThreadingHTTPServer(("0.0.0.0", port), Handler).serve_forever()
