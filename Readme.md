pip install fastapi uvicorn scylla-driver uuid6 redis

docker run --name scylla -p 9042:9042 -d scylladb/scylla:latest

docker run --name redis-local -p 6379:6379 -d redis:latest