# `run.bat` Manual

This project uses `run.bat` as the main Windows command-line entrypoint.

Run all commands from the repository root in `cmd.exe`.

## Build

Compile all Java sources and rebuild job jars:

```bat
run.bat build
```

## Start The Cluster

Start KVS, Flame, Query, and Frontend:

```bat
run.bat start --kvs 8001 8002 8003 --flame 9001 9002 9003
```

Start only KVS and Flame, without Query or Frontend:

```bat
run.bat start --kvs 8001 8002 8003 --flame 9001 9002 9003 --no-ui
```

Notes:
- `--kvs` takes a space-separated list of worker ports
- `--flame` takes a space-separated list of worker ports
- `start` reuses existing `data/<port>` shard folders when possible
- if the KVS topology changes, startup goes through the Java rebalance path

## Stop The Cluster

Stop KVS, Flame, Query, and Frontend JVMs started for this project:

```bat
run.bat stop
```

## Check Status

Show process and endpoint status:

```bat
run.bat status
```

## Crawl

Crawl from a seed URL:

```bat
run.bat crawl https://arxiv.org/ --limit 2000 --host arxiv.org
```

Notes:
- `Crawler` clears `pt-crawl` and `hosts` at startup
- `--host arxiv.org` keeps the crawl constrained to arXiv

## Index

Build `pt-pages` and `pt-index` from `pt-crawl`:

```bat
run.bat index
```

Notes:
- `Indexer` clears `pt-pages` and `pt-index` at startup
- you do not need to manually delete old index tables before rerunning `index`

## PageRank

Build `pt-pageranks`:

```bat
run.bat pagerank --threshold 0.01 --coverage 100
```

Meaning:
- `--threshold`: convergence threshold
- `--coverage`: percentage of pages that must satisfy the threshold

## Query API

Call the query service:

```bat
run.bat query "quantum graph" --pos 10
```

This requires Query to already be running on port `8100`.

## Default Ports

- KVS coordinator: `8000`
- KVS workers: `8001+`
- Flame coordinator: `9000`
- Flame workers: `9001+`
- Query: `8100`
- Frontend: `8080`

## Recommended End-To-End Workflow

Fresh run:

```bat
run.bat build
run.bat start --kvs 8001 8002 8003 --flame 9001 9002 9003 --no-ui
run.bat crawl https://arxiv.org/ --limit 2000 --host arxiv.org
run.bat index
run.bat pagerank --threshold 0.01 --coverage 100
run.bat stop
run.bat start --kvs 8001 8002 8003 --flame 9001 9002 9003
```

Then open:

- Frontend: `http://localhost:8080`
- Query API: `http://localhost:8100/query?query=quantum&pos=10`
- KVS coordinator: `http://localhost:8000`
- Flame coordinator: `http://localhost:9000`

## Important Limitations

- `run.bat` does not currently have a dedicated `serve` subcommand for starting only Query and Frontend.
- If the cluster is already running with `--no-ui`, the simplest supported way to add the website is:

```bat
run.bat stop
run.bat start --kvs 8001 8002 8003 --flame 9001 9002 9003
```

- Alternatively, you can start Query and Frontend manually:

```bat
set CP=classes;integrated/lib/lucene-analysis-common-10.0.0.jar;integrated/lib/lucene-core-10.0.0.jar
java -cp "%CP%" cis5550.jobs.Query 8100 localhost:8000
java -cp "%CP%" cis5550.frontend.Frontend 8080 localhost:8100
```
