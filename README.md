<h1 align="center">Hako-crawler</h1>

A CLI crawler for [ln.hako.vn](https://ln.hako.vn). Feature:cache chapter HTML for archiving and resume, records crawl progress in JSON, and embeds covers and chapter illustrations for offline reading. Longrun scraping session focused

## Install

From the repository directory, use [uv](https://docs.astral.sh/uv/) with Python 3.11 or newer on Linux or macOS. Category state locking uses `fcntl`, which is not available on native Windows.

```bash
uv sync --no-dev
uv run hako_fast.py --help
```

## Usage

Download a series by slug or full series URL. You can pass several inputs in one command:

```sh
uv run python hako_fast.py  --chapter-workers 1 \
  --output-dir epubs -v 11045-adachi-to-shimamura
```

To use a list, put one slug or series URL per line in a UTF-8 text file such as `series.txt`. Blank lines and text after `#` are ignored.

```sh
uv run hako_fast.py --chapter-workers 1 \
  --output-dir epubs series.txt
```

### Discover series by category

```sh
# Preview the first five discovered series without downloading any chapters.
uv run hako_fast.py  --category yuri --max 5 --dry-run

# Download up to five series that match both categories.
uv run hako_fast.py  --chapter-workers 1 \
  --category 'yuri, comedy' --intersect --max 5 --output-dir epubs -v
```

Comma-separated categories are combined by union unless you pass `--intersect`. `--max` limits how many series are selected **after** discovery; it does not limit listing-page requests. A dry run still fetches listings if needed and can update local state and catalog files.


### Useful options

Run `uv run hako_fast.py` for the complete option list.

## Resume and local files

If you interrupt a crawl with `Ctrl+C`, rerun the same command with the same output directory to resume. The crawler reuses valid cached chapter HTML, resumes category discovery from its saved position, and skips series with a validated EPUB. To retry just the failed series, pass the output directory's `failed.txt` as an input file.

| Path | Contents |
| --- | --- |
| `<output-dir>/<slug>.epub` | The validated EPUB, with embedded images where available. |
| `<output-dir>/failed.txt` | Failed series URLs, one per line, when failures occur. |
| `chapters/<slug>/<volume>/<chapter-id>.html` | Cached chapter HTML. |
| `chapters/<slug>/.progress.json` | Per-series chapter progress. |
| `state-<category>.json` | Category listing and crawl progress. Multiple categories use sorted names joined with `+`. |
| `catalog.json` | Series metadata and completed EPUB records used to avoid duplicate downloads across categories. |

The chapter cache, category state, and default catalog live beside `hako_fast.py`, not under `--output-dir`.

## Optional login

Public chapters do not require login. For authorized account use, install the optional `use-login` extra and set `HAKO_USER` and `HAKO_PASS` in your environment. Keep credentials and `.hako_profile*` browser profiles private and out of version control.

```sh
uv sync --no-dev --extra use-login
```

Use `uv run --no-dev --extra use-login python hako_fast.py` instead of the base command when you need the extra.
