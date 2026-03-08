# CIS5550 Distributed Search Engine

Pipeline:
- crawl
- index
- rank
- search

Main entrypoint on Windows: [run.bat](c:\Users\ryan\Downloads\Fa24-CIS5550-Project-CyberSquad-integrate_webserver_kvs_flame\run.bat)

## Quick Start

Build:

```bat
run.bat build
```

Start a 3 KVS + 3 Flame cluster without the website:

```bat
run.bat start --kvs 8001 8002 8003 --flame 9001 9002 9003 --no-ui
```

Crawl arXiv:

```bat
run.bat crawl https://arxiv.org/ --limit 2000 --host arxiv.org
```

Build the index:

```bat
run.bat index
```

Compute PageRank:

```bat
run.bat pagerank --threshold 0.01 --coverage 100
```

Restart with the website enabled:

```bat
run.bat stop
run.bat start --kvs 8001 8002 8003 --flame 9001 9002 9003
```

## URLs

- Frontend: `http://localhost:8080`
- Query API: `http://localhost:8100/query?query=quantum&pos=10`
- KVS coordinator: `http://localhost:8000`
- Flame coordinator: `http://localhost:9000`

## Useful Commands

```bat
run.bat status
run.bat query "graph neural networks" --pos 10
run.bat stop
```

## Notes

- Run commands from `cmd.exe` at the repo root.
- KVS data is stored under `data/<port>`.
- Flame runtime state is stored under `runtime/`.
- Full command reference: [RUNBAT.md](c:\Users\ryan\Downloads\Fa24-CIS5550-Project-CyberSquad-integrate_webserver_kvs_flame\RUNBAT.md)
