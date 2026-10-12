# 2. Setup guide (Windows + WSL)

Follow this top to bottom once. At the end, `python -m airline_lake doctor` *which we need to implement*
prints five `[ OK ]` lines and you are ready to write code.


**Where commands go.** Part A uses Windows PowerShell. Everything from Part B
onward is typed into the **Ubuntu** terminal (that is WSL). Lines starting
with `#` are comments - do not type them.

---

## Part A - Windows: install WSL and Docker (once per computer)

### A1. Install WSL with Ubuntu

WSL is a real Linux system running inside Windows. The whole project lives
there, because that is the environment Docker uses.

1. Open the Start menu, type `PowerShell`, right-click it, choose **Run as administrator**.
2. Run:
   ```powershell
   wsl --install -d Ubuntu-24.04
   ```
3. Restart the computer if asked.
4. Open **Ubuntu** from the Start menu. The first time, it asks you to invent
   a Linux username and password.

### A2. Install Docker Desktop

1. Download and install Docker Desktop from <https://www.docker.com/products/docker-desktop/>.
   Leave "Use WSL 2 instead of Hyper-V" ticked.
2. Start Docker Desktop and wait until it says the engine is running.
3. Go to **Settings -> Resources -> WSL integration**, switch on your Ubuntu
   distribution, and click **Apply & restart**. This step is the one people
   miss - without it, `docker` does not exist inside Ubuntu.

### A3. Check Docker works from Ubuntu

In the Ubuntu terminal:

```bash
docker --version
docker compose version
docker run --rm hello-world
```

The last one should print "Hello from Docker!". If you see
`command not found`, redo A2 step 3. If you see `permission denied`, close and
reopen the Ubuntu terminal.

Docker Desktop must be running whenever you work on the project.

---

## Part B - Ubuntu: tools and the repository (once per computer)

### B1. Install the tools

```bash
sudo apt update
sudo apt install -y python3 python3-venv python3-pip git gh make unzip openssl
python3 --version
```

The version must be **3.11 or newer** (Ubuntu 24.04 gives 3.12). If it is
older, you are on an older Ubuntu - install 24.04 as in A1.

### B2. Tell Git who you are and sign in to GitHub

```bash
git config --global user.name  "Your Name"
git config --global user.email "you@example.com"
gh auth login
```

For `gh auth login` choose: **GitHub.com -> HTTPS -> Yes -> Login with a web
browser**. It shows a code and opens a page for you to paste it into.

### B3. Clone the team's empty repository

Keep projects in your Linux home folder, **not** under `/mnt/c/...`. Files on
the Windows side are several times slower from WSL and cause permission
problems with Docker.

```bash
mkdir -p ~/projects
cd ~/projects
gh repo clone Data-Lake-for-Batch-Analytics/Airline-Data-Lake
```

## Part C - Start Garage

All commands from here are run from the repository folder
(`cd ~/projects/YOUR-REPO`).

### C1. Create your private secrets file

```bash
bash scripts/make-env.sh
```

This writes a file called `.env` holding four random values: two that Garage
needs internally, and an access key ID plus secret (think username and
password) that the pipeline uses to read and write files. Every teammate
generates their own. `.env` is listed in `.gitignore`, so Git ignores it.

### C2. Start it

```bash
docker compose up -d
```

The first time, Docker downloads the Garage image. `-d` means
"run in the background". On that first start Garage automatically:

- sets itself up as a single-machine storage cluster,
- creates the access key from your `.env`,
- creates a bucket named `airline-lake` and gives that key full access.

### C3. Check it

```bash
docker compose ps
```

Under STATUS you want `Up ... (healthy)`. It can say `(health: starting)` for
the first ten seconds.

Now ask Garage what it has:

```bash
docker compose exec garage /garage status
docker compose exec garage /garage bucket list
docker compose exec garage /garage key list
```

You should see something like:

```
==== HEALTHY NODES ====
ID                Hostname      Address         Tags       Zone  Capacity   DataAvail  Version
c22677a6a2528ff7  1a2b3c4d5e6f  127.0.0.1:3901  [default]  dc1   252.0 GiB  ...        v2.4.1

ID                Created     Global aliases  Local aliases
f21335778211b4b0  2026-10-09  airline-lake

ID                                  Created     Name                Expiration
GK55a19f9fd9c415af8ced575f1b293eab  2026-10-09  default access key  never
```

One healthy node, one bucket called `airline-lake`, one key whose ID matches
`LAKE_S3_ACCESS_KEY_ID` in your `.env`. That is a working data lake with
nothing in it yet.

---

## Part D - Python environment

### D1. Create and activate a virtual environment

```bash
python3 -m venv .venv
source .venv/bin/activate
```

Prompt now starts with `(.venv)`. **You must run the `source` line again
every time you open a new terminal.**

### D2. Install the project and its libraries

```bash
pip install --upgrade pip
pip install -e ".[dev]"
```

This reads `pyproject.toml` and installs boto3, DuckDB, PyArrow, PyYAML,
python-dotenv, pytest and ruff. The `-e` means "editable": code changes
take effect immediately, with no reinstalling.

### D3. Run the setup check

```bash
python -m airline_lake doctor
```

Expected:

```
Checking your Airline Data Lake setup...

[ OK ] Settings and secrets load - bucket 'airline-lake' at http://localhost:3900
[ OK ] Garage is running and the bucket exists
[ OK ] Upload and download return identical bytes - 33 bytes
[ OK ] PyArrow writes Parquet and DuckDB queries it inside Garage - DuckDB read 3 rows from Garage
[ OK ] Local working folders are writable - var/, var/tmp/

All checks passed. You are ready to start coding.
```

The fourth line is the whole project in miniature: Python wrote a Parquet file,
stored it in Garage, and DuckDB ran SQL against it there. The first run needs
internet, because DuckDB downloads its S3 add-on ("httpfs") once.

### D4. Run the tests

```bash
pytest
```

Expected: `5 passed, 4 skipped`. The four skipped tests are waiting for the
first module you will write.

### D5. Open it in VS Code (recommended)

Install VS Code on Windows and add the **WSL** extension. Then, from the
repository folder in Ubuntu:

```bash
code .
```

VS Code opens connected to WSL. Choose the interpreter at `.venv/bin/python`
when it asks (or `Ctrl+Shift+P` -> "Python: Select Interpreter").

**Setup is complete.** Go to [03-build-plan.md](03-build-plan.md).

---

## Everyday commands

```bash
cd ~/projects/YOUR-REPO
source .venv/bin/activate        # every new terminal

docker compose up -d             # start Garage
docker compose ps                # is it up?
docker compose logs garage       # what is it saying?
docker compose down              # stop it; data is kept

python -m airline_lake doctor    # is everything healthy?
pytest                           # all tests
pytest -m "not integration"      # only tests that do not need Garage
ruff check src tests             # style check
```

`make help` lists short versions of these (`make up`, `make doctor`, `make test`...).

**Wipe everything and start clean** (deletes all data stored in Garage):

```bash
docker compose down -v
docker compose up -d
```

---

## When something goes wrong

| What you see | Likely cause and fix |
|---|---|
| `docker: command not found` in Ubuntu | Docker Desktop is not running, or WSL integration is off (A2 step 3). |
| `Missing. Run - bash scripts/make-env.sh` | No `.env` yet. Run that script. |
| `port is already allocated` / `address already in use` | Something else is using port 3900 or 3903. Run `docker ps` to find an old container and `docker stop` it. |
| `docker compose ps` shows `Restarting` or `unhealthy` | Run `docker compose logs garage` and read the last lines. An edited `garage.toml` with a typo is the usual cause. |
| doctor: `Could not connect to the endpoint URL` | Garage is not running. `docker compose up -d`, wait ten seconds. |
| doctor: `Environment variable ... is not set` | No `.env`, or you are not in the repository folder. |
| doctor: `AuthorizationHeaderMalformed` | The region is not `garage`. Check `region:` in `config/project.yml`. |
| doctor: `Forbidden` / `AccessDenied` | Your `.env` keys are not ones Garage knows. Simplest fix: the "wipe everything" commands above. |
| doctor: `Failed to download extension "httpfs"` | No internet on the first run, or a firewall blocking `extensions.duckdb.org`. Try another network once; it is cached afterwards. |
| `No module named airline_lake` | The virtual environment is not active (`source .venv/bin/activate`), or D2 was skipped. |
| `bad interpreter` or `$'\r': command not found` running a script | The file has Windows line endings because it was edited or cloned on the Windows side. Re-clone inside WSL (B3). |
| Everything is very slow | The project is under `/mnt/c/`. Move it to `~/projects`. |
| `error: externally-managed-environment` from pip | The virtual environment is not active. |

## A note on what was tested

This starter was checked against Garage **v2.4.1** using the same
`garage.toml`, the same `--single-node --default-bucket` flags and the same
environment variables as `compose.yaml`: first start, restart with existing
data, and the full `doctor` run all passed (the DuckDB step with DuckDB 1.5.5;
a fresh install gives you the newer 1.5.6). It was run as a locally built
Garage binary rather than through the Docker image, so the Docker-specific
parts of `compose.yaml` (image download, port mapping, volumes, health check)
are written from Garage's documentation and have not been executed. If C2 or
C3 misbehaves, `docker compose logs garage` is the first place to look.
