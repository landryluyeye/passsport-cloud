from pymongo import MongoClient

# Requires the PyMongo package.
# https://api.mongodb.com/python/current

client = MongoClient('mongodb://localhost:27017/')
result = client['passsport']['activations'].aggregate([
    {
        '$match': {
            'saison': '2024-2025',
            'dep': {
                '$ne': None
            }
        }
    }, {
        '$group': {
            '_id': '$dep',
            'activations': {
                '$sum': 1
            },
            'pass_ars': {
                '$sum': {
                    '$cond': [
                        {
                            '$and': [
                                {
                                    '$gte': [
                                        '$age', 6
                                    ]
                                }, {
                                    '$lte': [
                                        '$age', 17
                                    ]
                                }, {
                                    '$in': [
                                        '$organisme', [
                                            'CAF', 'MSA'
                                        ]
                                    ]
                                }
                            ]
                        }, 1, 0
                    ]
                }
            }
        }
    }, {
        '$lookup': {
            'from': 'departements',
            'localField': '_id',
            'foreignField': '_id',
            'as': 'd'
        }
    }, {
        '$unwind': '$d'
    }, {
        '$project': {
            '_id': 0,
            'dep': '$_id',
            'nom': '$d.nom',
            'region': '$d.region',
            'activations': 1,
            'pass_ars': 1,
            'pour_1000_jeunes_6_17': {
                '$round': [
                    {
                        '$multiply': [
                            1000, {
                                '$divide': [
                                    '$activations', {
                                        '$add': [
                                            '$d.pop_6_13', '$d.pop_14_17'
                                        ]
                                    }
                                ]
                            }
                        ]
                    }, 1
                ]
            },
            'recours_ars_pct': {
                '$round': [
                    {
                        '$multiply': [
                            100, {
                                '$divide': [
                                    '$pass_ars', '$d.enfants_ars_2024'
                                ]
                            }
                        ]
                    }, 1
                ]
            }
        }
    }, {
        '$sort': {python scripts/09_chargement_mysql.py
            'recours_ars_pct': 1
        }
    }
])
for doc in result:
    print(doc)