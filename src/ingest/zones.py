import argparse
import logging
import sys

import requests

from src.common import add_env_argument, layer_path, load_config
from src.ingest.download import download_file

log = logging.getLogger("ingest.zones")

def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser(description="Download the TLC Taxi-Zone Lookup CSV")
    parser.add_argument("--force", action="store_true", help="Re-Download even if the file exists")
    add_env_argument(parser)
    args = parser.parse_args()

    config = load_config(args.env)
    reference = config["reference"]
    url = reference["zones_url"]
    target = layer_path(config, "landing") / reference["dataset"] / url.rsplit("/",1)[-1]

    if target.exists() and not args.force:
        log.info("Already downloaded, skipping: %s (use --force to re-download)",target)
        return 0
    log.info("Downloading %s", url)
    try:
        size = download_file(url,target, timeout=config["source"]["timeout_seconds"])
    except requests.HTTPError as err:
        log.error("HTTP %s for %s",err.response.status_code, url)
        return 1

    except (requests.ConnectionError, requests.Timeout) as err:
        log.error("Network Problem: %s",err)
        return 1

    log.info("Saved %s (%.1f KB)", target, size/1_000)
    return 0

if __name__ == "__main__":
    sys.exit(main())