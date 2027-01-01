"""Serve synthetic career sites on 127.0.0.1 for a manual demo of the backend (no real websites).

    uv run python scripts/serve_synthetic_site.py --port 8900 --jobs 120 --name demo

Sites are reachable as ``http://<name>.synthetic.test:<port>/careers``. The backend processes need
``JM_FIXTURE_HOST_SUFFIXES='[".synthetic.test"]'`` so that the URL guard maps these hosts to 127.0.0.1;
no DNS lookup is made. Listing JSON is at ``/api/jobs`` and descriptions at ``/jobs/<id>``.
"""

from __future__ import annotations

import argparse
import pathlib
import sys

import uvicorn

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

from tests.fixtures.synthetic_site import Site, SyntheticWeb, make_jobs  # noqa: E402


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--port", type=int, default=8900)
    parser.add_argument("--jobs", type=int, default=120)
    parser.add_argument("--name", action="append", help="site name; repeat for several companies")
    parser.add_argument("--page-size", type=int, default=10)
    args = parser.parse_args()
    web = SyntheticWeb()
    web.port = args.port
    for index, name in enumerate(args.name or ["demo"]):
        jobs = make_jobs(args.jobs, prefix=chr(ord("J") + index))
        for job in jobs:
            job.updated_at = job.posted_at
        host = web.add(name, Site(jobs, page_size=args.page_size))
        print(f"serving {len(jobs)} jobs at http://{host}:{args.port}/careers", flush=True)
    uvicorn.run(web, host="127.0.0.1", port=args.port, log_level="warning", lifespan="off")


if __name__ == "__main__":
    main()
