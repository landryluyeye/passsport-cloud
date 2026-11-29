from pymongo import MongoClient

client = MongoClient("mongodb://localhost:27017/")
pipeline = [
    {"$group": {
        "_id": {"saison": "$saison", "tranche": "$tranche"},
        "activations": {"$sum": 1},
        "filles": {"$sum": {"$cond": [{"$eq": ["$sexe", "F"]}, 1, 0]}}
    }},
    {"$project": {"_id": 0, "saison": "$_id.saison", "tranche": "$_id.tranche",
                  "activations": 1, "filles": 1}},
    {"$sort": {"saison": 1, "tranche": 1}}
]
result = client["passsport"]["activations"].aggregate(pipeline)
for doc in result:
    print(doc)