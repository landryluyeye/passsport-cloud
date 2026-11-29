import os
from urllib.parse import unquote
from dotenv import load_dotenv
from pymongo import MongoClient

load_dotenv(r"C:\projets\passsport-cloud\.env", override=True)
uri = os.getenv("MONGO_ATLAS_URI", "")

identifiants, adresse = uri.split("://", 1)[-1].rsplit("@", 1)
utilisateur, mdp = identifiants.split(":", 1)
mdp = unquote(mdp)
print("Utilisateur lu :", repr(utilisateur))
print("Longueur du mot de passe :", len(mdp))
print("Chevrons ou espaces dans le mdp :", any(c in mdp for c in "<> \"'"))
print("Adresse lue :", adresse)

client = MongoClient(uri, serverSelectionTimeoutMS=10000)
print(client.admin.command("ping"))
print("Connexion Atlas OK")