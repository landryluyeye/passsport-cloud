import os
from dotenv import load_dotenv
from neo4j import GraphDatabase

load_dotenv(r"C:\projets\passsport-cloud\.env", override=True)
uri = os.getenv("NEO4J_URI", "")
user = os.getenv("NEO4J_USER")
pwd = os.getenv("NEO4J_PASSWORD") or ""
print("URI lue :", uri, "| utilisateur :", repr(user), "| longueur mdp :", len(pwd))

hote = uri.split("://")[-1]
for schema in ("neo4j+s", "neo4j+ssc", "bolt+s"):
    try:
        with GraphDatabase.driver(f"{schema}://{hote}", auth=(user, pwd)) as d:
            d.verify_connectivity()
        print(f"[OK ] {schema}")
    except Exception as e:
        print(f"[KO ] {schema} : {e}")