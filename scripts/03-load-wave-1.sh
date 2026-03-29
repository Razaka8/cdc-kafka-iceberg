#!/bin/bash

docker container cp ./sql/sample-data/wave-1-initial.sql psql-src:/home


docker exec psql-src psql -U user1 -d mydb_1 -f /home/wave-1-initial.sql

echo "Insertion des données wave-1 réussi!!"