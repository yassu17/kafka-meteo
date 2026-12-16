"""Accès HDFS (WebHDFS) et chemins /hdfs-data/{country}/{city}/...

Pour les tests locaux, HDFS_LOCAL_ROOT=/un/dossier remplace HDFS par le disque.
"""
import os

LOCAL = os.environ.get("HDFS_LOCAL_ROOT")
WEBHDFS = "http://namenode:9870"
# URI lue par Spark (ex. spark.read.json(f"{SPARK_URI}/hdfs-data/*/*/alerts.json"))
SPARK_URI = ("file://" + LOCAL) if LOCAL else "hdfs://namenode:9000"
_client = None


def propre(texte):
    """Nom de dossier sûr : pas de « / »."""
    return str(texte).replace("/", "-").strip() or "inconnu"


def dossier_ville(pays, ville, *suite):
    return "/".join(["/hdfs-data", propre(pays), propre(ville), *[str(s) for s in suite]])


def _hdfs():
    global _client
    if _client is None:
        from hdfs import InsecureClient
        _client = InsecureClient(WEBHDFS, user="root")
    return _client


def write_text(path, text, overwrite=True):
    if LOCAL:
        cible = LOCAL + path
        os.makedirs(os.path.dirname(cible), exist_ok=True)
        with open(cible, "w", encoding="utf-8") as f:
            f.write(text)
    else:
        _hdfs().write(path, data=text, encoding="utf-8", overwrite=overwrite)


def append_text(path, text):
    if LOCAL:
        cible = LOCAL + path
        os.makedirs(os.path.dirname(cible), exist_ok=True)
        with open(cible, "a", encoding="utf-8") as f:
            f.write(text)
    else:
        # Un seul datanode : l'append WebHDFS échoue (pipeline impossible à réparer).
        # On relit le fichier existant puis on le réécrit en entier (volumes faibles).
        ancien = ""
        if _hdfs().status(path, strict=False) is not None:
            with _hdfs().read(path, encoding="utf-8") as f:
                ancien = f.read()
        _hdfs().write(path, data=ancien + text, encoding="utf-8", overwrite=True)


def lister(path):
    """Noms des entrées d'un dossier HDFS (liste vide si le dossier n'existe pas)."""
    if LOCAL:
        cible = LOCAL + path
        return sorted(os.listdir(cible)) if os.path.isdir(cible) else []
    res = _hdfs().list(path, status=False) if _hdfs().status(path, strict=False) else []
    return sorted(res)


def lire_texte(path):
    """Contenu d'un fichier HDFS ('' s'il n'existe pas)."""
    if LOCAL:
        cible = LOCAL + path
        return open(cible, encoding="utf-8").read() if os.path.isfile(cible) else ""
    if _hdfs().status(path, strict=False) is None:
        return ""
    with _hdfs().read(path, encoding="utf-8") as f:
        return f.read()
