# Load test: aggregated streams under overload

This test compares two versions of depeche_db while messages are written faster than the projectors can merge them.

- [Part 1: Results](#part-1-results) is a summary for the team.
- [Part 2: How to run the test](#part-2-how-to-run-the-test) explains how to repeat it.

# Part 1: Results

**The old code (v0.15.0) permanently lost 36% of the messages of one aggregated stream. The new code lost none, even with half the CPU.**

## The question

In v0.15.0, a projector with a backlog can merge a message far ahead of the others. The lookback window follows the newest merged message, so it can move past messages which are still waiting. Those are never merged.

Unit tests show this step by step. This test checks whether it also happens with real processes under load, and whether the fix holds.

## The setup

```mermaid
flowchart LR
    writer["Writer<br/>30 threads"] --> db[("Postgres 16<br/>1.5 CPUs, 1 GB")]
    subgraph w1["Worker 1 (limited CPU)"]
        e1["ThreadedExecutor<br/>2 projectors, 4 consumers"]
    end
    subgraph w2["Worker 2 (limited CPU)"]
        e2["ThreadedExecutor<br/>2 projectors, 4 consumers"]
    end
    db <--> e1
    db <--> e2
```

- **Load:** normal traffic, then six hours of overload, then recovery with more CPU for the workers.
- **Messages:** mostly one message per stream, like in a backfill. About 2% go to a stream which was touched before. Some transactions commit late.
- **Time is compressed:** one simulated hour takes 30 seconds. The lookback is one simulated hour.

Four setups ran side by side:

| Setup | Code | CPUs per worker | Purpose |
|---|---|---|---|
| Old code, overloaded | v0.15.0 | 0.1 | Does the problem occur? |
| New code, same limits | this branch | 0.1 | Does the fix help? |
| New code, half the CPU | this branch | 0.05 | Does it survive a longer backlog? |
| Old code, enough CPU | v0.15.0 | 0.8 | Is the backlog really the trigger? |

## Result 1: Only the old code never catches up

![Stored and merged messages over time in the four setups](charts/stored-vs-merged.svg)

After the overload, the new code merges everything that is left. The old code stops with a gap, because it considers itself done.

| Setup | `all_events`: stored | `all_events`: lost | `company`: stored | `company`: lost |
|---|---|---|---|---|
| Old code, overloaded | 48,981 | **17,437** | 34,365 | **562** |
| New code, same limits | 47,284 | 0 | 33,185 | 0 |
| New code, half the CPU | 50,186 | 0 | 35,241 | 0 |
| Old code, enough CPU | 29,189 | 0 | 20,490 | 0 |

## Result 2: The head jumps ahead in the old code only

![How far the head got ahead of messages merged later](charts/head-ahead.svg)

As soon as the head is further ahead than the lookback, waiting messages fall out of the window. The 8 to 10 minutes in the other setups are expected: they come from the transactions which commit up to 10 simulated minutes late. This is what the lookback is for.

## Result 3: A long backlog is safe with the new code

![Age of the oldest unmerged message with the new code](charts/backlog.svg)

With half the CPU, the oldest message waited for 4.8 simulated hours. That is far longer than the lookback, and still nothing was lost.

## What this means

- **A backlog alone does not lose messages.** The order of merging does.
- **The loss is silent.** No projector or consumer reported an error. The consumers handled every *merged* message exactly once and in order, but they never saw the lost ones.
- **Streams are hit differently.** With the old code, `all_events` lost 36% and `company` 1.6%. In an earlier run, `company` lost nothing.
- **More CPU only hides the problem.** The old code works as long as it keeps up.

## Limits of this test

- **Three runs.** The numbers above are from the third run, which used the code with the `out_of_order_policy` option. In the first two, the old code lost 18,255 of 49,190 (37%) and 14,690 of 48,982 (30%) messages in `all_events`, and 680 and 0 in `company`. The new code lost none in all three runs. So the amount varies, and the `company` stream is not always affected.
- **Small data set.** There are about 50,000 messages per setup. The test shows that messages are not lost, not how fast a large installation is.
- **The load is not identical.** The writer shares the database with the workers. In the setup with enough CPU, it wrote only about 60% as many messages.
- **Transactions longer than the lookback** can still lose messages. This is a known limit and not part of this test.

# Part 2: How to run the test

## You need

- Docker
- Python 3.12 or newer. `run.py` has no other dependencies.
- `matplotlib` for the charts only
- About 10 free CPU cores and 7 GB of memory to run all four setups at once

## Run it

From the root of the repository:

```sh
python load_test/run.py
```

This compares `v0.15.0` with your working tree and takes about 6 minutes, plus the first image build. It prints a table and writes one JSON file per setup to `load_test/results/`, **replacing the existing ones**.

Then draw the charts:

```sh
pip install matplotlib
python load_test/plot.py
```

The numbers in Part 1 are not updated automatically.

## Options

| Option | Default | Meaning |
|---|---|---|
| `--old`, `--new` | `v0.15.0`, `WORKTREE` | The versions to compare: a git ref, or `WORKTREE` for your current files |
| `--stacks` | all four | Run only some setups, e.g. `--stacks old-overload new-overload` |
| `--overload` | `180` | Length of the overload in seconds |
| `--rate` | `1500` | Messages per second the writer aims for. Slow commits usually keep it well below that. |
| `--hour` | `30` | Length of a simulated hour in seconds. The lookback follows it. |
| `--timeout` | `600` | Stop a setup after this many seconds, even if it has not caught up |
| `--output` | `load_test/results` | Where to write the JSON files |

`plot.py` needs the results of all four setups. The CPU limits are in `STACKS` at the top of `run.py`.

To try something without touching the committed results:

```sh
python load_test/run.py --old v0.15.0 --new my-branch --output /tmp/results
python load_test/plot.py --results /tmp/results --charts /tmp/charts --format png
```

## Read the results

| Field | Good | Meaning |
|---|---|---|
| `caught_up` | `true` | **Check this first.** If it is `false`, unmerged messages may just be waiting. Use a higher `--timeout`. |
| `lost` | `0` | Stored messages which were never merged |
| `head_ahead_seconds` | below `hour_seconds` | How far the head got ahead of messages which were merged later |
| `stream_order_errors` | `0` | Messages which are in the wrong order within their stream |
| `consumers` | `handled` = `distinct`, no `order_errors` | Whether each consumer got every merged message exactly once and in order |

**Is it really overloaded?** Compare `stored` and `merged` in the samples. In the overloaded setups, `oldest_unmerged_seconds` must rise above `hour_seconds`. If it does not, your machine is faster than ours: lower the CPU limits in `STACKS` or raise `--rate`.

## How it works

| File | Purpose |
|---|---|
| `run.py` | Starts the containers, takes a sample every 3 seconds, checks the final state and cleans up |
| `app.py` | Runs in the containers: creates the tables, and acts as worker or writer |
| `plot.py` | Draws the charts |
| `Dockerfile` | Python image with the dependencies. The code itself is mounted. |

- **One change to the tested code:** depeche_db recalculates its lookback window once the head has moved by one hour. This hour is hard-coded, so `run.py` shortens it in a temporary copy of *both* versions.
- **When is a message lost?** Not while it is waiting. A setup is only checked after everything else has been merged and 1.5 simulated hours of normal traffic have passed.

## Troubleshooting

- **`expected one hard-coded hour`:** the code of the window cache has changed. Adapt `export_version` in `run.py`.
- **Containers are left over** after the script was killed:

  ```sh
  docker ps -aq --filter name=depeche-lt- | xargs -r docker rm -f -v
  docker network ls -q --filter name=depeche-lt- | xargs -r docker network rm
  ```

- **Look into a running setup:**

  ```sh
  docker logs depeche-lt-old-overload-worker1
  docker exec -it depeche-lt-old-overload-db psql -U postgres
  ```
